package memory

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"

	"yanshi/internal/clock"
	kernel "yanshi/internal/memory"
)

// Embedder 计算文本的嵌入向量（由模型网关提供）。
type Embedder interface {
	Embed(ctx context.Context, model string, texts []string) ([][]float32, error)
}

// DefaultMaxPerUser 是每个 EndUser 在每个业务线的 Memory 上限（§5）。
const DefaultMaxPerUser = 500

// MaxContentRunes 是单条 Memory 的长度上限：Memory 应是一句陈述，而不是文档。
const MaxContentRunes = 300

type Service struct {
	Embedder   Embedder
	EmbedModel string
	Clock      clock.Clock
	MaxPerUser int
	// Location 是解读有效期与注明记录日期的时区，默认 Asia/Shanghai。
	Location *time.Location
}

func (s *Service) max() int {
	if s.MaxPerUser > 0 {
		return s.MaxPerUser
	}
	return DefaultMaxPerUser
}

func (s *Service) embedding() bool { return s.Embedder != nil && s.EmbedModel != "" }

var (
	idCardRE   = regexp.MustCompile(`\d{17}[\dXx]`)
	digitRunRE = regexp.MustCompile(`\d[\d -]{14,24}\d`)
)

// SensitiveNumber 拒绝明显的证件号与银行卡号。其余敏感个人信息（金融、精确位置等）由写入指令约束；健康信息按业务线开关处理（ADR-0022）。
// 这些也留待内容安全能力进一步识别。
func SensitiveNumber(content string) bool {
	content = norm.NFKC.String(content)
	if idCardRE.MatchString(strings.NewReplacer(" ", "", "-", "", "\t", "").Replace(content)) {
		return true
	}
	for _, run := range digitRunRE.FindAllString(content, -1) {
		digits := strings.NewReplacer(" ", "", "-", "").Replace(run)
		if len(digits) >= 16 && len(digits) <= 19 && luhn(digits) {
			return true
		}
	}
	return false
}

func luhn(digits string) bool {
	sum, double := 0, false
	for i := len(digits) - 1; i >= 0; i-- {
		d := int(digits[i] - '0')
		if double {
			if d *= 2; d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

type SaveRequest struct {
	BusinessLine, EndUser string
	SessionID, CallID     string
	Category              Category
	Content               string
	// Replaces 非空时，写入后将其标记为被新条目取代。目标须同类别并仍有效。
	Replaces string
	// ValidUntil 非空时是有效期最后一天（当地日期 YYYY-MM-DD）。
	ValidUntil string
	// At 非零时作为记录时间，供导入与评测使用。
	At time.Time
}

func (r SaveRequest) writeRequest() kernel.WriteRequest {
	return kernel.WriteRequest{
		BusinessLine: r.BusinessLine, EndUser: r.EndUser, SessionID: r.SessionID, CallID: r.CallID,
		Category: r.Category, Content: r.Content, HasOptions: r.Replaces != "" || r.ValidUntil != "" || !r.At.IsZero(),
	}
}

const (
	// KeepSuperseded 与 KeepExpired 是失效、过期的 Memory 作为历史保留的时长（§11）。
	KeepSuperseded = 180 * 24 * time.Hour
	KeepExpired    = 30 * 24 * time.Hour
)

// ValidateReplacement 保持兼容 Schema 的替换规则。
func ValidateReplacement(m *Memory, category Category, at time.Time) error {
	if m.Category != category {
		return fmt.Errorf("%w: memory %s is %s, not %s; use memory_forget and memory_save to move it", ErrRejected, m.ID, m.Category, category)
	}
	if !validAt(m, at) {
		return fmt.Errorf("%w: memory %s is no longer valid", ErrNotFound, m.ID)
	}
	return nil
}

func (s *Service) location() *time.Location {
	if s.Location != nil {
		return s.Location
	}
	return shanghai
}

var shanghai = func() *time.Location {
	l, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return time.FixedZone("CST", 8*3600)
	}
	return l
}()

// status 注明一条历史记忆为何不再有效："，10-22 被 mem_x 取代"或"，10-25 已过期"；有效的为空。
func (s *Service) status(m *Memory) string {
	switch {
	case m.SupersededBy != "":
		return "，" + s.Date(m.SupersededAt) + " 被 " + m.SupersededBy + " 取代"
	case !m.ValidUntil.IsZero() && !s.Clock.Now().Before(m.ValidUntil):
		return "，" + s.Date(m.ValidUntil.Add(-time.Second)) + " 后已过期"
	case !m.ValidUntil.IsZero():
		return "，有效至 " + s.Date(m.ValidUntil.Add(-time.Second))
	}
	return ""
}

// Date 是 t 在当地的日期（YYYY-MM-DD），召回与检索的结果据此注明记录日期。
func (s *Service) Date(t time.Time) string { return t.In(s.location()).Format(time.DateOnly) }

// Check 做写入之前没有副作用的检查（类别、长度、敏感信息、健康许可、有效期），Save 的第一步就是它。除健康许可读
// 同意记录（有缓存）外不依赖存储。Worker 在审批与写入闸门之前调用它（capability.Checker）：注定被拒绝的写入不去打扰用户。
// 读不到同意记录时不下结论（返回 nil）：Save 会再查一次，读失败时写入失败，不能把一次读失败当作拒绝交给模型。
func (s *Service) Check(ctx context.Context, r SaveRequest) error {
	_, _, err := s.check(ctx, r, kernel.WholeSourceWrite(ctx))
	if err != nil && !errors.Is(err, ErrRejected) {
		return nil
	}
	return err
}

func (s *Service) normalizeWrite(r SaveRequest, whole bool) (content string, until time.Time, err error) {
	content = r.Content
	if !whole {
		content = strings.TrimSpace(content)
	}
	if r.ValidUntil != "" {
		d, err := time.ParseInLocation(time.DateOnly, r.ValidUntil, s.location())
		if err != nil {
			return "", time.Time{}, fmt.Errorf("%w: valid_until %q must be a date YYYY-MM-DD", ErrRejected, r.ValidUntil)
		}
		until = d.AddDate(0, 0, 1)
		if !s.Clock.Now().Before(until) {
			return "", time.Time{}, fmt.Errorf("%w: valid_until %s has already passed; an expired fact need not be remembered", ErrRejected, r.ValidUntil)
		}
	}
	return content, until, nil
}

func (s *Service) check(ctx context.Context, r SaveRequest, whole bool) (content string, until time.Time, err error) {
	content, until, err = s.normalizeWrite(r, whole)
	if err != nil {
		return "", time.Time{}, err
	}
	// 类别是模型自报的：内容是健康信息（不论关于谁）时只能写入 health，否则换个类别就绕过了业务线的同意（ADR-0022）。
	term := healthTerm(content)
	switch {
	case !ValidCategory(r.Category):
		return "", time.Time{}, fmt.Errorf("%w: unknown category %q", ErrRejected, r.Category)
	case strings.TrimSpace(content) == "":
		return "", time.Time{}, fmt.Errorf("%w: content is empty", ErrRejected)
	case utf8.RuneCountInString(content) > MaxContentRunes:
		return "", time.Time{}, fmt.Errorf("%w: content longer than %d characters; store one short statement", ErrRejected, MaxContentRunes)
	case SensitiveNumber(content):
		return "", time.Time{}, fmt.Errorf("%w: sensitive personal information (ID or bank card numbers) must not be stored", ErrRejected)
	}
	if r.Category != Health && term == "" {
		return content, until, nil
	}
	// 只有健康信息才读同意记录：其他写入不因同意存储而变慢或失败。
	allowed, err := kernel.CheckConsent(ctx, HealthConsent)
	if err != nil {
		return "", time.Time{}, err
	}
	switch {
	case !allowed:
		// 业务线未开启与该 EndUser 未同意（或已撤回）用同一个原因：给模型看的文本不区分两者（ADR-0022 修订）。
		what := "health information"
		if term != "" {
			what = fmt.Sprintf("%q is health information (about anyone, including family members), which", term)
		}
		return "", time.Time{}, fmt.Errorf("%w: %s is not enabled for this business line (it requires the user's separate consent); "+
			"do not save it under another category or in other words, and tell the user it cannot be remembered", ErrRejected, what)
	case term != "" && r.Category != Health:
		return "", time.Time{}, fmt.Errorf("%w: %q is health information (about anyone, including family members); save it with category health", ErrRejected, term)
	}
	return content, until, nil
}

// Save 解析兼容 Schema，把写入意图交给绑定的内核编辑器。
func (s *Service) Save(ctx context.Context, r SaveRequest) (*Memory, error) {
	editor := kernel.EditorFromContext(ctx)
	if editor == nil {
		return nil, ErrRejected
	}
	content, until, err := s.check(ctx, r, kernel.BoundSourceWrite(ctx))
	if err != nil {
		return nil, err
	}
	write := r.writeRequest()
	write.Content = content
	o := kernel.WriteOptions{
		Replaces: r.Replaces, Recorded: r.At, ValidUntil: until,
		Max: s.max(),
	}
	if s.embedding() {
		o.Embed = func(ctx context.Context, content string) (*Vector, error) {
			v, err := s.Embedder.Embed(ctx, s.EmbedModel, []string{content})
			if err != nil {
				return nil, fmt.Errorf("embed: %w", err)
			}
			return &Vector{Model: s.EmbedModel, Values: v[0]}, nil
		}
	}
	return editor.Save(write, o)
}

// DuplicateSimilarity 是视为同一条事实的文本相似度下限：只合并几乎相同的表述（标点、空白、个别字的差别）。
const DuplicateSimilarity = 0.85

var literalRE = regexp.MustCompile(`[A-Za-z0-9@._%+-]+`)

// literals 返回内容中的字母数字串（号码、邮箱、链接的片段），排序去重。
func literals(s string) []string {
	out := literalRE.FindAllString(strings.ToLower(s), -1)
	slices.Sort(out)
	return slices.Compact(out)
}

// Duplicate 只合并几乎相同的文本，号码、邮箱等字母数字串须完全相同。
func Duplicate(a, b string) bool {
	return TextSimilarity(a, b) >= DuplicateSimilarity && slices.Equal(literals(a), literals(b))
}

func idsOf(hits []Hit) []string {
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.ID
	}
	return out
}

// Related 给写入方提示同类别可能被取代的记忆。
func (s *Service) Related(ctx context.Context, m *Memory, limit int) ([]Hit, error) {
	reader := kernel.ReaderFromContext(ctx)
	if reader == nil {
		return nil, ErrRejected
	}
	all, err := reader.Candidates(kernel.Query{Own: true, Category: m.Category, Limit: s.max(), ExcludeID: m.ID})
	if err != nil {
		return nil, err
	}
	for i := range all {
		all[i].Score = TextSimilarity(m.Content, all[i].Content)
	}
	return resolve(reader, rank(all, limit), false)
}

// Recall 决定候选 ID 的顺序。Worker 用内核权威记录重建召回正文。
func (s *Service) Recall(ctx context.Context, reader kernel.Reader, text string, limit int) ([]string, error) {
	hits, err := s.selectHits(ctx, reader, text, limit, false)
	return idsOf(hits), err
}

func (s *Service) Search(ctx context.Context, text string, limit int, history bool) ([]Hit, error) {
	reader := kernel.ReaderFromContext(ctx)
	if reader == nil {
		return nil, ErrRejected
	}
	hits, err := s.selectHits(ctx, reader, text, limit, history)
	if err != nil {
		return nil, err
	}
	return resolve(reader, hits, history)
}

func (s *Service) selectHits(ctx context.Context, reader kernel.Reader, text string, limit int, history bool) ([]Hit, error) {
	q := kernel.Query{History: history, PerScope: s.max()}
	if s.embedding() && strings.TrimSpace(text) != "" {
		v, err := s.Embedder.Embed(ctx, s.EmbedModel, []string{text})
		if err != nil {
			return nil, fmt.Errorf("embed: %w", err)
		}
		// 带历史的向量查询要给随后过滤跨线历史留出候选。
		q.PerScope, q.Limit = 0, 2*limit
		q.Vector = &Vector{Model: s.EmbedModel, Values: v[0]}
	}
	hits, err := reader.Candidates(q)
	if err != nil {
		return nil, err
	}
	if q.Vector == nil {
		for i := range hits {
			hits[i].Score = TextSimilarity(text, hits[i].Content)
		}
		hits = rank(hits, limit)
	}
	if len(hits) > limit {
		hits = hits[:limit]
	}
	return hits, nil
}

func resolve(reader kernel.Reader, hits []Hit, history bool) ([]Hit, error) {
	if len(hits) == 0 {
		return hits, nil
	}
	rows, err := reader.Read(idsOf(hits), history)
	if err != nil {
		return nil, err
	}
	scores := make(map[string]float64, len(hits))
	for _, h := range hits {
		scores[h.ID] = h.Score
	}
	for i := range rows {
		rows[i].Score = scores[rows[i].ID]
	}
	return rows, nil
}

// List 对管理入口已授权的自有条目执行用户指定的排序。
func List(rows []*Memory, q string, limit int) []Hit {
	hits := make([]Hit, len(rows))
	for i, m := range rows {
		hits[i] = Hit{Memory: m}
		if q != "" {
			hits[i].Score = TextSimilarity(q, m.Content)
		}
	}
	if q != "" {
		return rank(hits, limit)
	}
	if len(hits) > limit {
		hits = hits[:limit]
	}
	return hits
}
