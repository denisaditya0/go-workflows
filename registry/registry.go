// Package registry maps workflow and activity names to their Go function
// implementations so the worker can resolve a task to the code that handles it.
// It is populated via RegisterWorkflow/RegisterActivity and read by the worker
// and executor. See docs/architecture.md.
package registry

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"

	"github.com/denisaditya0/go-workflows/v2/internal/args"
	"github.com/denisaditya0/go-workflows/v2/internal/common/fn"
)

type Registry struct {
	sync.RWMutex

	workflowMap map[string]any
	activityMap map[string]any
}

// New creates a new registry instance.
func New() *Registry {
	return &Registry{
		workflowMap: make(map[string]any),
		activityMap: make(map[string]any),
	}
}

type registerConfig struct {
	Name string
}

func (r *Registry) RegisterWorkflow(workflow any, opts ...RegisterOption) error {
	cfg := registerOptions(opts).applyRegisterOptions(registerConfig{})
	name := cfg.Name
	if name == "" {
		name = fn.Name(workflow)
	}

	wfType := reflect.TypeOf(workflow)
	if wfType.Kind() != reflect.Func {
		return &ErrInvalidWorkflow{"workflow is not a function"}
	}

	if wfType.NumIn() == 0 {
		return &ErrInvalidWorkflow{"workflow does not accept context parameter"}
	}

	if !args.IsOwnContext(wfType.In(0)) {
		return &ErrInvalidWorkflow{"workflow does not accept context as first parameter"}
	}

	if wfType.NumOut() == 0 {
		return &ErrInvalidWorkflow{"workflow must return error"}
	}

	if wfType.NumOut() > 2 {
		return &ErrInvalidWorkflow{"workflow must return at most two values"}
	}

	errType := reflect.TypeOf((*error)(nil)).Elem()
	if (wfType.NumOut() == 1 && !wfType.Out(0).Implements(errType)) ||
		(wfType.NumOut() == 2 && !wfType.Out(1).Implements(errType)) {
		return &ErrInvalidWorkflow{"workflow must return error as last return value"}
	}

	r.Lock()
	defer r.Unlock()

	if _, ok := r.workflowMap[name]; ok {
		return &ErrWorkflowAlreadyRegistered{fmt.Sprintf("workflow with name %q already registered", name)}
	}
	r.workflowMap[name] = workflow

	return nil
}

func (r *Registry) RegisterActivity(activity any, opts ...RegisterOption) error {
	cfg := registerOptions(opts).applyRegisterOptions(registerConfig{})

	t := reflect.TypeOf(activity)

	// Activities on struct
	if t.Kind() == reflect.Pointer && t.Elem().Kind() == reflect.Struct {
		return r.registerActivitiesFromStruct(activity)
	}

	// Activity as function
	name := cfg.Name
	if name == "" {
		name = fn.Name(activity)
	}

	if err := checkActivity(reflect.TypeOf(activity)); err != nil {
		return err
	}

	r.Lock()
	defer r.Unlock()

	if _, ok := r.activityMap[name]; ok {
		return &ErrActivityAlreadyRegistered{fmt.Sprintf("activity with name %q already registered", name)}
	}
	r.activityMap[name] = activity

	return nil
}

func (r *Registry) registerActivitiesFromStruct(a interface{}) error {
	// Enumerate functions defined on a
	v := reflect.ValueOf(a)
	t := v.Type()

	r.Lock()
	defer r.Unlock()

	for i := 0; i < v.NumMethod(); i++ {
		mv := v.Method(i)
		mt := t.Method(i)

		// Ignore private methods
		if mt.PkgPath != "" {
			continue
		}

		if err := checkActivity(mt.Type); err != nil {
			return err
		}

		name := mt.Name
		r.activityMap[name] = mv.Interface()
	}

	return nil
}

func checkActivity(actType reflect.Type) error {
	if actType.Kind() != reflect.Func {
		return &ErrInvalidActivity{"activity not a func"}
	}

	if actType.NumOut() == 0 {
		return &ErrInvalidActivity{"activity must return error"}
	}

	errType := reflect.TypeOf((*error)(nil)).Elem()
	if !actType.Out(actType.NumOut() - 1).Implements(errType) {
		return &ErrInvalidWorkflow{"activity must return error as last return value"}
	}

	return nil
}

func (r *Registry) GetWorkflow(name string) (any, error) {
	r.RLock()
	defer r.RUnlock()

	if workflow, ok := r.workflowMap[name]; ok {
		return workflow, nil
	}

	return nil, errors.New("workflow not found")
}

func (r *Registry) GetActivity(name string) (interface{}, error) {
	r.RLock()
	defer r.RUnlock()

	if activity, ok := r.activityMap[name]; ok {
		return activity, nil
	}

	return nil, errors.New("activity not found")
}

// WorkflowNames returns the registered workflow names, sorted.
func (r *Registry) WorkflowNames() []string {
	r.RLock()
	names := make([]string, 0, len(r.workflowMap))
	for name := range r.workflowMap {
		names = append(names, name)
	}
	r.RUnlock()

	sort.Strings(names)
	return names
}

// ActivityNames returns the registered activity names, sorted.
func (r *Registry) ActivityNames() []string {
	r.RLock()
	names := make([]string, 0, len(r.activityMap))
	for name := range r.activityMap {
		names = append(names, name)
	}
	r.RUnlock()

	sort.Strings(names)
	return names
}
