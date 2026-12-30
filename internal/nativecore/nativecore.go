// Package nativecore holds the process's native core: compiled once, and
// called for its pure functions by every package that needs one, such as
// the payload envelope, stream names and frames, run keys and a queue's
// routing.
package nativecore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"

	native "github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

var (
	coreOnce sync.Once
	coreErr  error
	theCore  *native.Core
)

// Core returns the process's native core, compiled once, or loaded from the
// compile cache Options names.
func Core(ctx context.Context) (*native.Core, error) {
	coreOnce.Do(func() { theCore, coreErr = native.New(context.WithoutCancel(ctx), Options()...) })
	return theCore, coreErr
}

// preload starts the compile once, so opening more Worlds starts no more
// goroutines.
var preload sync.Once

// Preload compiles the process's native core in the background, so it is
// ready, or closer to it, when the first delivery or call needs it. A World
// calls it when it is opened. An error is returned by the calls that use the
// core.
func Preload() {
	preload.Do(func() { go Core(context.Background()) })
}

// CacheDirEnv names the environment variable that sets the directory the
// compiled native core is cached in. Unset, the core is cached under the
// user's cache directory (os.UserCacheDir), and "off" caches nothing. The
// process compiles the core when the directory holds no compiled core and
// stores it there when the directory is writable; a directory it can't
// use, or no user cache directory, leaves it compiling each time.
const CacheDirEnv = "WORKFLOW_CORE_CACHE_DIR"

// Options returns the options the process's native core is compiled with,
// from CacheDirEnv.
func Options() []native.Option {
	switch dir := os.Getenv(CacheDirEnv); dir {
	case "":
		return nil
	case "off":
		return []native.Option{native.WithoutCache()}
	default:
		return []native.Option{native.WithCacheDir(dir)}
	}
}

// pure holds the idle instances pure calls run on. A pure call takes
// microseconds, so the instances are few: at most one per processor that
// runs Go code at once, which bounds the calls that run at once; a call
// beyond it waits for an instance. The wait is on a condition rather than a
// channel, so a call in a synctest bubble shares the instances with calls
// outside it.
var pure struct {
	sync.Mutex
	idle    []*native.Instance
	running int
	free    sync.Cond
}

func init() { pure.free.L = &pure.Mutex }

// acquire waits for a slot of the pure calls that run at once.
func acquire() {
	pure.Lock()
	for pure.running >= max(runtime.GOMAXPROCS(0), 1) {
		pure.free.Wait()
	}
	pure.running++
	pure.Unlock()
}

// release frees the slot acquire took.
func release() {
	pure.Lock()
	pure.running--
	pure.Unlock()
	pure.free.Signal()
}

// Pure answers call, one of the core's pure functions. A call the core
// refuses returns its message as the error.
func Pure(call protocol.PureCall) (protocol.PureReply, error) {
	ctx := context.Background()
	encoded, err := protocol.Marshal(call)
	if err != nil {
		return protocol.PureReply{}, err
	}
	acquire()
	defer release()
	instance, err := take(ctx)
	if err != nil {
		return protocol.PureReply{}, err
	}
	output, err := instance.Pure(ctx, encoded)
	if status, ok := errors.AsType[*native.StatusError](err); ok && status.Status != statusPanicked {
		give(instance)
		return protocol.PureReply{}, errors.New(status.Message)
	}
	if err != nil {
		// The instance may hold a trapped module.
		instance.Close(ctx)
		return protocol.PureReply{}, err
	}
	give(instance)
	var reply protocol.PureReply
	if err := protocol.Unmarshal(output, &reply); err != nil {
		return protocol.PureReply{}, fmt.Errorf("workflow: decode native core reply: %w", err)
	}
	return reply, nil
}

// statusPanicked is the status of a call the core panicked in.
const statusPanicked = 4

func take(ctx context.Context) (*native.Instance, error) {
	pure.Lock()
	if n := len(pure.idle); n > 0 {
		instance := pure.idle[n-1]
		pure.idle = pure.idle[:n-1]
		pure.Unlock()
		return instance, nil
	}
	pure.Unlock()
	c, err := Core(ctx)
	if err != nil {
		return nil, err
	}
	return c.Instantiate(ctx)
}

func give(instance *native.Instance) {
	pure.Lock()
	defer pure.Unlock()
	pure.idle = append(pure.idle, instance)
}
