package localworld

import (
	"context"
	"errors"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetParams) (worlds.Hook, error) {
	if err := checkID("hook ID", string(input.HookID)); err != nil {
		return worlds.Hook{}, err
	}
	var hook worlds.Hook
	err := w.read(ctx, func(s *store) error {
		record, err := s.getHook(input.HookID)
		if err != nil {
			return err
		}
		if record == nil {
			return &worlds.HookNotFoundError{Token: string(input.HookID)}
		}
		if available, err := s.hookAvailable(*record, w.clock()); err != nil || !available {
			if err == nil {
				err = &worlds.HookNotFoundError{Token: string(input.HookID)}
			}
			return err
		}
		hook, err = hookView(*record, s.committed(record.RunID), input.ResolveData)
		return err
	})
	return hook, err
}

// hookAvailable reports whether a hook's row is readable at now: one that
// is not disposed, while its run is unfinished or its token retention
// lasts.
func (s *store) hookAvailable(record hookRecord, now time.Time) (bool, error) {
	if disposal, err := s.getDisposal(record.HookID); err != nil || disposal != nil {
		return false, err
	}
	if record.TokenRetentionUntil != nil && record.TokenRetentionUntil.After(now) {
		return true, nil
	}
	run, err := s.getRunAnyTag(record.RunID)
	if errors.Is(err, worlds.ErrRunNotFound) {
		return false, nil
	}
	return err == nil && !run.Status.Terminal(), err
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenParams) (worlds.Hook, error) {
	// The token's owner answers while its hook is readable. One snapshot
	// reads both: a claim moves the token and deletes the previous owner's
	// hook in one commit.
	var hook worlds.Hook
	err := w.read(ctx, func(s *store) error {
		owner, err := s.getToken(input.Token)
		if err != nil {
			return err
		}
		if owner == nil {
			return &worlds.HookNotFoundError{Token: input.Token}
		}
		record, err := s.getHook(owner.HookID)
		if err != nil {
			return err
		}
		if record == nil || record.Token != input.Token {
			return &worlds.HookNotFoundError{Token: input.Token}
		}
		if available, err := s.hookAvailable(*record, w.clock()); err != nil {
			return err
		} else if !available {
			return &worlds.HookNotFoundError{Token: input.Token}
		}
		hook, err = hookView(*record, s.committed(record.RunID), input.ResolveData)
		return err
	})
	return hook, err
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListParams) (worlds.PaginatedResponse[worlds.Hook], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 20)
	var page worlds.PaginatedResponse[worlds.Hook]
	err := w.read(ctx, func(s *store) error {
		records, err := s.listHooks(input.RunID)
		if err != nil {
			return err
		}
		hooks := make([]worlds.Hook, 0, len(records))
		now := w.clock()
		for _, record := range records {
			if available, err := s.hookAvailable(record, now); err != nil {
				return err
			} else if !available {
				continue
			}
			hook, err := hookView(record, s.committed(record.RunID), input.ResolveData)
			if err != nil {
				return err
			}
			hooks = append(hooks, hook)
		}
		page = entityPage(hooks, input.Pagination, func(hook worlds.Hook) (time.Time, string) { return hook.CreatedAt, string(hook.HookID) })
		return nil
	})
	return page, err
}
