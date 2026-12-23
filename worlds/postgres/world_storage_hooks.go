package postgresworld

import (
	"context"
	"errors"
	"fmt"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
	"github.com/jackc/pgx/v5"
)

func (w *World) HooksGet(ctx context.Context, input worlds.HooksGetParams) (worlds.Hook, error) {
	hook, err := scanHook(w.pool.QueryRow(ctx, w.q(`SELECT `+hookColumns(input.ResolveData)+` FROM workflow.workflow_hooks h`+hookJoin(input.ResolveData, "$2")+` WHERE h.hook_id = $1 AND `+hookAvailable("$2")), input.HookID, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: string(input.HookID)}
	}
	return hook, err
}

// hookAvailable is the condition on hooks h under which a hook is readable
// at the time the argument at names: while its token retention lasts or its
// run is unfinished.
func hookAvailable(at string) string {
	return "(h.token_retention_until > " + at + " OR EXISTS (SELECT 1 FROM workflow.workflow_runs ar WHERE ar.id = h.run_id AND ar.status IN ('pending', 'running')))"
}

func (w *World) HooksGetByToken(ctx context.Context, input worlds.HooksGetByTokenParams) (worlds.Hook, error) {
	// The token's owner answers while its hook is readable. An expired
	// retention counts as released without writing: the token's row goes
	// with the next claim of it.
	hook, err := scanHook(w.pool.QueryRow(ctx, w.q(`SELECT `+hookColumns(input.ResolveData)+` FROM workflow.workflow_hook_tokens t
		JOIN workflow.workflow_hooks h ON h.hook_id = t.hook_id`+hookJoin(input.ResolveData, "$2")+` WHERE t.token = $1 AND `+hookAvailable("$2")), input.Token, w.now()))
	if errors.Is(err, pgx.ErrNoRows) {
		return worlds.Hook{}, &worlds.HookNotFoundError{Token: input.Token}
	}
	return hook, err
}

func (w *World) HooksList(ctx context.Context, input worlds.HooksListParams) (worlds.PaginatedResponse[worlds.Hook], error) {
	input.Pagination = input.Pagination.WithDefaults(worlds.SortOrderAscending, 100)
	var q query
	at := q.arg(w.now())
	q.where(hookAvailable(at))
	if input.RunID != "" {
		q.where("h.run_id = " + q.arg(input.RunID))
	}
	descending := input.Pagination.SortOrder == worlds.SortOrderDescending
	q.keyset(input.Pagination.Cursor, "h.hook_id", descending)
	rows, err := w.pool.Query(ctx, w.q(`SELECT `+hookColumns(input.ResolveData)+` FROM workflow.workflow_hooks h`+hookJoin(input.ResolveData, at)+q.clause()+order("h.hook_id", descending)+q.limit(input.Pagination.Limit)), q.args...)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	hooks, err := collect(rows, scanHook)
	if err != nil {
		return worlds.PaginatedResponse[worlds.Hook]{}, err
	}
	return keysetPage(hooks, input.Pagination.Limit, func(hook worlds.Hook) string { return string(hook.HookID) }), nil
}

// hookColumns are the columns scanHook reads from hooks as h, with the
// metadata from the event hookJoin joins, unless resolve is ResolveDataNone.
func hookColumns(resolve worlds.ResolveData) string {
	metadata := "me.type, me.payload_cbor"
	if resolve == worlds.ResolveDataNone {
		metadata = "NULL::varchar, NULL::bytea"
	}
	return "h.hook_id, h.run_id, h.resume_context, h.token, " + metadata + ", coalesce(h.is_webhook, false), coalesce(h.is_system, false), h.created_at, h.token_retention_until, h.claimed_from, coalesce(h.spec_version, 0)"
}

// hookJoin joins the event holding the hook's metadata, its hook_created or
// its run's run_created for a start hook, unless resolve is
// ResolveDataNone. at is the parameter holding the current time.
func hookJoin(resolve worlds.ResolveData, at string) string {
	if resolve == worlds.ResolveDataNone {
		return ""
	}
	return " LEFT JOIN workflow.workflow_events me ON me.run_id = h.run_id AND me.id = 'evnt_' || lpad(h.metadata_slot::text, 26, '0')" + runLive("h.run_id", at)
}

func scanHook(row pgx.Row) (worlds.Hook, error) {
	var hook worlds.Hook
	var metadataType *worlds.EventType
	var resume, metadata, claimed []byte
	if err := row.Scan(&hook.HookID, &hook.RunID, &resume, &hook.Token, &metadataType, &metadata, &hook.IsWebhook, &hook.IsSystem, &hook.CreatedAt, &hook.TokenRetentionUntil, &claimed, &hook.SpecVersion); err != nil {
		return worlds.Hook{}, err
	}
	var decoded resumeContext
	if err := cbor.Unmarshal(resume, &decoded); err != nil {
		return worlds.Hook{}, fmt.Errorf("workflow/postgres: hook %s resume_context: %w", hook.HookID, err)
	}
	hook.ResumeContext = worlds.HookResumeContext(decoded)
	if metadataType != nil && metadata != nil {
		data, err := eventData(*metadataType, metadata)
		if err != nil {
			return worlds.Hook{}, err
		}
		if *metadataType == worlds.EventTypeRunCreated {
			// A start hook's metadata is in its run's run_created.
			if start := worlds.RunStartHook(data); start != nil {
				hook.Metadata = start.Metadata
			}
		} else {
			hook.Metadata = worlds.EventPayload(worlds.Event{EventType: *metadataType, Data: data})
		}
	}
	if len(claimed) > 0 {
		if err := cborDecoding.Unmarshal(claimed, &hook.ClaimedFrom); err != nil {
			return worlds.Hook{}, err
		}
	}
	hook.CreatedAt, hook.TokenRetentionUntil = hook.CreatedAt.UTC(), utc(hook.TokenRetentionUntil)
	return hook, nil
}

// resumeContext is a hook's resume_context: the part of its run that
// addresses the deliveries its payloads queue, as CBOR.
type resumeContext struct {
	DeploymentID        string            `cbor:"deploymentId"`
	WorkflowName        string            `cbor:"workflowName"`
	EncryptionPublicKey string            `cbor:"encryptionPublicKey,omitempty"`
	RunSpecVersion      int               `cbor:"runSpecVersion,omitempty"`
	WorkflowCoreVersion string            `cbor:"workflowCoreVersion,omitempty"`
	NodeVersion         string            `cbor:"nodeVersion,omitempty"`
	TraceCarrier        map[string]string `cbor:"traceCarrier,omitempty"`
}

// encodeResumeContext returns a hook's resume_context.
func encodeResumeContext(resume worlds.HookResumeContext) []byte {
	encoded, err := cbor.Marshal(resumeContext(resume))
	if err != nil {
		panic(err) // A struct of strings, an int and a string map always encodes.
	}
	return encoded
}
