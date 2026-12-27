package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
)

// benchCmd 先准备 Session 与订阅；开放式按固定计划提交，测量中不等上一条完成。
func benchCmd(args []string) error {
	if len(args) == 1 && args[0] == "echo" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runBenchEcho(ctx, os.Stdout)
	}
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	servers := fs.String("servers", "http://127.0.0.1:8080", "API 地址，逗号分隔；Session 轮流分配")
	sessions := fs.Int("sessions", 50, "闭环并发会话数或开放式复用池大小")
	userCount := fs.Int("users", 0, "模拟终端用户数，按会话轮流分配，0 表示每条会话使用独立用户")
	duration := fs.Duration("duration", 30*time.Second, "采样时长，不含预热与收尾")
	warmup := fs.Duration("warmup", 0, "同负载预热时长，预热提交不计入报告")
	rate := fs.Float64("rate", 0, "每秒请求提交数；大于 0 时按固定计划开放式到达")
	burstRate := fs.Float64("burst-rate", 0, "采样开始阶段的更高到达速率，随后恢复到 -rate")
	burstDuration := fs.Duration("burst-duration", 0, "高负载时长，包含在 -duration 内")
	reuse := fs.Bool("reuse-sessions", false, "固定速率下复用空闲会话，池满计为 client_capacity")
	targetID := fs.String("target", "bench", "Execution Target ID")
	key := cli.PrivateString(fs, "key", os.Getenv("YANSHI_KEY"), "业务线私钥；为空时不带令牌")
	success := fs.String("success-event", "execution_done", "成功标准为 execution_done 或 first_output_delivered")
	runTimeout := fs.Duration("run-timeout", 2*time.Minute, "单次执行的总等待上限，含 HTTP 提交")
	out := fs.String("out", "", "把结果写为 JSON")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected bench arguments")
	}
	if *runTimeout <= 0 {
		return errors.New("run-timeout must be positive")
	}
	load := benchLoad{rate: *rate, burstRate: *burstRate, warmup: *warmup, duration: *duration, burstDuration: *burstDuration}
	plan, err := load.plan(*sessions, *reuse)
	if err != nil {
		return err
	}
	owners := *userCount
	if owners < 0 || owners > plan.sessions {
		return errors.New("bench users must be between 0 and the number of allocated sessions")
	}
	if owners == 0 {
		owners = plan.sessions
	}
	var signing *auth.SigningKey
	if *key != "" {
		k, err := auth.LoadSigningKey(*key)
		if err != nil {
			return err
		}
		signing = k
	}
	urls := strings.Split(*servers, ",")
	for i := range urls {
		urls[i] = strings.TrimSpace(urls[i])
		parsed, err := url.Parse(urls[i])
		if err != nil || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return errors.New("servers must contain HTTP URLs")
		}
	}
	if *success != "execution_done" && *success != "first_output_delivered" {
		return errors.New("invalid -success-event")
	}
	rec := &benchRecorder{duration: *duration, burstDuration: *burstDuration, firstOutput: *success == "first_output_delivered"}
	var followers sync.WaitGroup
	makeUser := func(i int) *benchUser {
		u := &benchUser{urls: urls, target: *targetID, timeout: *runTimeout, rec: rec,
			followers: &followers, businessLine: "bench", endUser: fmt.Sprintf("bench-%d", i%owners)}
		if signing != nil {
			u.useSigningKey(signing)
		}
		u.cur.Store(int64(i))
		return u
	}
	count := plan.sessions
	users := make([]*benchUser, count)
	streams, stopStreams := context.WithCancel(context.Background())
	defer stopStreams()
	var setup sync.WaitGroup
	jobs := make(chan int)
	for range min(count, 32) {
		setup.Go(func() {
			for i := range jobs {
				u := makeUser(i)
				u.prepare(streams)
				users[i] = u
			}
		})
	}
	for i := range count {
		jobs <- i
	}
	close(jobs)
	setup.Wait()

	start := time.Now()
	rec.start = start.Add(*warmup)
	end := rec.start.Add(*duration)
	var work sync.WaitGroup
	if *rate > 0 {
		work.Go(func() { plan.run(users, start, rec, &work) })
	} else {
		for _, u := range users {
			work.Go(func() {
				for time.Now().Before(end) {
					u.runOne(time.Now())
					if u.setupErr != nil {
						time.Sleep(time.Second)
					}
				}
			})
		}
	}
	done := make(chan struct{})
	go func() { work.Wait(); close(done) }()
	reported := start
	progress := time.NewTicker(5 * time.Second)
	defer progress.Stop()
waiting:
	for {
		select {
		case now := <-progress.C:
			fmt.Fprintf(os.Stderr, "%5.0fs  %s\n", now.Sub(start).Seconds(), rec.brief(now.Sub(reported)))
			reported = now
		case <-done:
			break waiting
		}
	}
	stopStreams()
	followers.Wait()
	res := rec.result(count, len(urls))
	if *rate > 0 && res.Window.Planned != plan.measured {
		return fmt.Errorf("bench recorded %d of %d scheduled arrivals", res.Window.Planned, plan.measured)
	}
	for _, u := range users {
		if u.setupErr == nil {
			res.ReadySessions++
		}
	}
	res.Parameters = benchParameters{
		Servers: urls, Sessions: *sessions, Users: owners, ReuseSessions: *reuse, Rate: *rate,
		BurstRate: *burstRate, BurstDuration: burstDuration.String(),
		Duration: duration.String(), Warmup: warmup.String(), RunTimeout: runTimeout.String(),
		Target: *targetID, Authenticated: signing != nil,
	}
	b, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	if *out != "" {
		return os.WriteFile(*out, b, 0o600)
	}
	return nil
}
