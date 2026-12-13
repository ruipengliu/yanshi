package memory

import kernel "yanshi/internal/memory"

func CallMemoryID(r SaveRequest) (string, error) {
	return kernel.CallMemoryID(r.EndUser, r.BusinessLine, r.SessionID, r.CallID)
}
