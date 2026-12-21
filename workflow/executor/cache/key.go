package cache

import (
	"fmt"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
)

func getKey(instance *core.WorkflowInstance) string {
	return fmt.Sprintf("%s-%s", instance.InstanceID, instance.ExecutionID)
}
