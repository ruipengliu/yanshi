package snapshotcodec

// 只复用解压期间的临时字节。按容量分桶，单桶至多闲置四块，合计小于 32 MiB。
// 超过 4 MiB 的载荷单独分配。借用与归还都不等待其它请求。
const maxWorkspace = 4 << 20

var workspaces = func() []chan []byte {
	var buckets []chan []byte
	for size := minCompress; size <= maxWorkspace; size *= 2 {
		buckets = append(buckets, make(chan []byte, 4))
	}
	return buckets
}()

func borrowWorkspace(n int) ([]byte, chan []byte) {
	for i, bucket := range workspaces {
		size := minCompress << i
		if n > size {
			continue
		}
		select {
		case buf := <-bucket:
			return buf[:n], bucket
		default:
			return make([]byte, n, size), bucket
		}
	}
	return nil, nil
}

func returnWorkspace(buf []byte, bucket chan []byte) {
	// 解压错误可能发生在写入部分内容后，所以调用者也须在失败路径归还并清空。
	clear(buf)
	select {
	case bucket <- buf:
	default:
	}
}
