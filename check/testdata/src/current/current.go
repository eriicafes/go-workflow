package current

import "context"

//workflow:step maxRetries=2
func Charge(ctx context.Context, amount int) (string, error) { return "", nil }
