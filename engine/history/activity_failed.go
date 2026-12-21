package history

import "github.com/denisaditya0/go-workflows/v2/internal/workflowerrors"

type ActivityFailedAttributes struct {
	Error *workflowerrors.Error `json:"error,omitempty"`
}
