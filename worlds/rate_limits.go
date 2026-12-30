package worlds

import "errors"

// ErrRateLimitCallInvalid matches the error of a rate limit call a World
// refuses.
var ErrRateLimitCallInvalid = errors.New("workflow: invalid rate limit call")
