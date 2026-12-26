package runtime

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// rejectionError returns the error of a command the native core rejected,
// worded with go-workflow's API names for the check its code names. The
// core words its message as the Workflow SDK does, with its JavaScript API
// names; a code this does not word, or one missing the fields it needs,
// keeps that message.
func rejectionError(rejected *protocol.CommandReplyRejected) error {
	message, ok := rejectionWording(rejected.Code, rejected.Fields)
	if !ok {
		message = rejected.Message
	}
	if rejected.Code == "start_hook_options" {
		return startHookOptionsError(message)
	}
	return errors.New(message)
}

// rejectionWording returns go-workflow's wording of the check code refused
// a command with, and false for a code it does not word or whose fields are
// missing.
func rejectionWording(code string, fields map[string]protocol.Value) (string, bool) {
	text := func(name string) (string, bool) {
		value, ok := fields[name].(string)
		return value, ok
	}
	number := func(name string) (string, bool) {
		switch value := fields[name].(type) {
		case uint64, int64, float64:
			return fmt.Sprint(value), true
		}
		return "", false
	}
	duration := func(name string) (string, bool) {
		var ms float64
		switch value := fields[name].(type) {
		case uint64:
			ms = float64(value)
		case int64:
			ms = float64(value)
		case float64:
			ms = value
		default:
			return "", false
		}
		return (time.Duration(ms) * time.Millisecond).String(), true
	}
	sprintf := func(format string, values ...func() (string, bool)) (string, bool) {
		args := make([]any, len(values))
		for i, value := range values {
			arg, ok := value()
			if !ok {
				return "", false
			}
			args[i] = arg
		}
		return fmt.Sprintf(format, args...), true
	}
	field := func(read func(string) (string, bool), name string) func() (string, bool) {
		return func() (string, bool) { return read(name) }
	}
	switch code {
	case "hook_token_empty":
		return "workflow: hook token is empty", true
	case "start_hook_options":
		options, ok := fields["options"].([]any)
		if !ok {
			return "", false
		}
		names := make([]string, 0, len(options))
		for _, option := range options {
			if name, ok := option.(string); ok {
				names = append(names, hookOption(name))
			}
		}
		return "workflow: the run's start hook takes no " + joinOr(names), true
	case "webhook_retention":
		option, _ := text("option")
		return "workflow: webhooks don't support " + hookOption(option), true
	case "hook_retention_unsupported":
		option, _ := text("option")
		return "workflow: the World doesn't support " + hookOption(option), true
	case "hook_force_without_token":
		return "workflow: HookOptions.Force needs a Token", true
	case "webhook_force":
		return "workflow: webhooks don't support HookOptions.Force", true
	case "hook_force_unsupported":
		return "workflow: the World doesn't support HookOptions.Force", true
	case "rate_burst_invalid":
		return sprintf("workflow: RateLimitOptions.Burst must be at least 1, got %s", field(number, "burst"))
	case "rate_key_empty":
		return "workflow: RateLimitOptions.Key is empty", true
	case "rate_key_too_long":
		return sprintf("workflow: RateLimitOptions.Key is %s bytes, over the limit of %s", field(number, "bytes"), field(number, "max"))
	case "rate_limit_invalid":
		return sprintf("workflow: RateLimitOptions.Limit must be at least 1, got %s", field(number, "limit"))
	case "rate_period_invalid":
		return sprintf("workflow: RateLimitOptions.Period must be at least a millisecond, got %s", field(duration, "periodMs"))
	case "rate_period_too_long":
		return sprintf("workflow: RateLimitOptions.Period of %s is longer than a day", field(duration, "periodMs"))
	case "rate_burst_too_long":
		return sprintf("workflow: RateLimitOptions.Burst of %s saves up more than a day of %s calls per %s", field(number, "burst"), field(number, "limit"), field(duration, "periodMs"))
	case "rate_key_reserved":
		return sprintf("workflow: rate limit key %q has the reserved prefix %q without RateLimitOptions.AllowReservedKey", field(text, "key"), field(text, "prefix"))
	case "lock_key_empty":
		return "workflow: lock key is empty", true
	case "lock_key_too_long":
		return sprintf("workflow: lock key is %s bytes, over the limit of %s", field(number, "bytes"), field(number, "max"))
	case "lock_key_reserved":
		return sprintf("workflow: lock key %q has the reserved prefix %q without LockOptions.AllowReservedKey", field(text, "key"), field(text, "prefix"))
	case "lock_concurrency_invalid":
		return sprintf("workflow: LockOptions.Concurrency must be at least 1, got %s", field(number, "concurrency"))
	case "lock_lease_invalid":
		return sprintf("workflow: LockOptions.Lease must be from a minute to a day, got %s", field(duration, "leaseTtlMs"))
	case "attribute_key_reserved":
		return sprintf("workflow: attribute key %q has the reserved prefix %q without SetAttributesOptions.AllowReservedAttributes", field(text, "key"), field(text, "prefix"))
	case "attributes_too_large":
		return sprintf("workflow: attributes take %s bytes, over the limit of %s", field(number, "bytes"), field(number, "max"))
	}
	return "", false
}

// hookOption returns the HookOptions field of a createHook() option the
// native core names; an option it does not know keeps its name.
func hookOption(option string) string {
	switch option {
	case "metadata":
		return "HookOptions.Metadata"
	case "minRetention":
		return "HookOptions.MinRetention"
	case "experimental_force":
		return "HookOptions.Force"
	case "token":
		return "HookOptions.Token"
	}
	return option
}

// joinOr joins names as a list: "a", "a or b", "a, b or c".
func joinOr(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " or " + names[len(names)-1]
}
