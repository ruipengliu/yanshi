package nodesdk

import "fmt"

// ReadLimit is the maximum number of bytes returned when reading a text file.
const ReadLimit = 64 << 10

// TruncatedNotice is appended when a file exceeds ReadLimit so models know the content is partial
// rather than drawing conclusions from only the first 64 KiB.
func TruncatedNotice(size int64) string {
	return fmt.Sprintf("\n…【已截断：文件共 %d 字节，只返回了前 %d 字节。需要完整内容时，请用 upload_file 上传为 artifact，在云端沙箱中用代码处理。】", size, ReadLimit)
}
