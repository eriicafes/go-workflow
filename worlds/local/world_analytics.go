package localworld

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/eriicafes/go-workflow/worlds"
)

const (
	// defaultAnalyticsLimit is the page size of a list that names none.
	defaultAnalyticsLimit = 40
	// maxAnalyticsLimit is the largest page a list returns.
	maxAnalyticsLimit = 100
	// maxAttributeFilters is the most attributes a list filters by.
	maxAttributeFilters = 8
)

// analytics is the World's worlds.Analytics, a type of its own because its
// RunsGet and RunsList share names with the World's storage methods.
type analytics struct {
	worlds.LogAnalytics
	world *World
}

func (a analytics) RunsGet(ctx context.Context, input worlds.AnalyticsRunsGetInput) (worlds.AnalyticsRun, error) {
	// Analytics runs carry no payloads, so the run record alone answers.
	var run worlds.AnalyticsRun
	err := a.world.read(ctx, func(s *store) error {
		record, err := s.getRun(input.RunID)
		run = worlds.NewAnalyticsRun(record.Run)
		return err
	})
	return run, err
}

func (a analytics) RunsList(ctx context.Context, input worlds.AnalyticsRunsListInput) (worlds.PaginatedResponse[worlds.AnalyticsRun], error) {
	pagination, err := analyticsPage(input.Pagination, worlds.SortOrderDescending)
	if err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsRun]{}, err
	}
	var filter analyticsFilter
	if err := filter.runs(input.WorkflowName, input.StartTime, input.EndTime); err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsRun]{}, err
	}
	if len(input.Status) > 0 {
		statuses := make([]any, len(input.Status))
		for i, status := range input.Status {
			statuses[i] = string(status)
		}
		filter.where("status IN ("+strings.TrimSuffix(strings.Repeat("?, ", len(statuses)), ", ")+")", statuses...)
	}
	if err := filter.attributes(input.Attributes); err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsRun]{}, err
	}
	after, direction := ">", "ASC"
	if pagination.SortOrder == worlds.SortOrderDescending {
		after, direction = "<", "DESC"
	}
	if position := parseEntityCursor(pagination.Cursor); position != nil && position.id == "" {
		filter.where("created_at "+after+" ?", position.at)
	} else if position != nil {
		filter.where("(created_at, run_id) "+after+" (?, ?)", position.at, position.id)
	}
	// The page's IDs come first, so only its rows' documents are read.
	order := " ORDER BY created_at " + direction + ", run_id " + direction
	query := "SELECT " + runColumns + " FROM runs WHERE run_id IN (SELECT run_id FROM runs" + filter.clause() + order + " LIMIT ?)" + order
	runs := []worlds.AnalyticsRun{}
	err = a.world.read(ctx, func(s *store) error {
		rows, err := s.q.QueryContext(s.ctx, query, append(filter.args, pagination.Limit+1)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			record, err := s.scanRun("", rows)
			if err != nil {
				return err
			}
			runs = append(runs, worlds.NewAnalyticsRun(record.Run))
		}
		return rows.Err()
	})
	if err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsRun]{}, err
	}
	return pageOf(runs, pagination.Limit, func(run worlds.AnalyticsRun) string {
		return entityCursor(run.CreatedAt, string(run.RunID))
	}), nil
}

func (a analytics) AttributesList(ctx context.Context, input worlds.AnalyticsAttributesListInput) (worlds.PaginatedResponse[worlds.AnalyticsAttribute], error) {
	pagination, err := analyticsPage(input.Pagination, worlds.SortOrderAscending)
	if err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsAttribute]{}, err
	}
	var filter analyticsFilter
	if err := filter.runs(input.WorkflowName, input.StartTime, input.EndTime); err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsAttribute]{}, err
	}
	filter.where("attr.type = 'text'")
	after, direction := ">", "ASC"
	if pagination.SortOrder == worlds.SortOrderDescending {
		after, direction = "<", "DESC"
	}
	// The cursor is the last returned key.
	if pagination.Cursor != "" {
		filter.where("attr.key "+after+" ?", pagination.Cursor)
	}
	query := "SELECT attr.key, count(*), min(created_at), max(" + dateField("updatedAt") + ") FROM runs, json_each(runs.doc, '$.attributes') AS attr" +
		filter.clause() + " GROUP BY attr.key ORDER BY attr.key " + direction + " LIMIT ?"
	attributes := []worlds.AnalyticsAttribute{}
	err = a.world.read(ctx, func(s *store) error {
		rows, err := s.q.QueryContext(s.ctx, query, append(filter.args, pagination.Limit+1)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var attribute worlds.AnalyticsAttribute
			var firstSeen int64
			var lastSeen string
			if err := rows.Scan(&attribute.Key, &attribute.RunCount, &firstSeen, &lastSeen); err != nil {
				return err
			}
			updated, err := parseTime(lastSeen)
			if err != nil {
				return err
			}
			attribute.FirstSeenAt, attribute.LastSeenAt = time.UnixMilli(firstSeen).UTC(), time.UnixMilli(updated).UTC()
			attributes = append(attributes, attribute)
		}
		return rows.Err()
	})
	if err != nil {
		return worlds.PaginatedResponse[worlds.AnalyticsAttribute]{}, err
	}
	return pageOf(attributes, pagination.Limit, func(attribute worlds.AnalyticsAttribute) string { return attribute.Key }), nil
}

// analyticsFilter is the conditions of a query of runs, with their arguments.
type analyticsFilter struct {
	conditions []string
	args       []any
}

func (f *analyticsFilter) where(condition string, args ...any) {
	f.conditions = append(f.conditions, condition)
	f.args = append(f.args, args...)
}

// clause returns the WHERE clause of the conditions, empty without any.
func (f *analyticsFilter) clause() string {
	if len(f.conditions) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(f.conditions, " AND ")
}

// runs selects the runs of workflowName, when it is set, that were active
// between start and end, both or neither of which are set: created by end,
// and not finished before start.
func (f *analyticsFilter) runs(workflowName string, start, end *time.Time) error {
	if workflowName != "" {
		f.where("workflow_name = ?", workflowName)
	}
	switch {
	case start == nil && end == nil:
		return nil
	case start == nil || end == nil:
		return fmt.Errorf("%w: StartTime and EndTime must be set together", worlds.ErrInvalidArgument)
	case start.After(*end):
		return fmt.Errorf("%w: StartTime is after EndTime", worlds.ErrInvalidArgument)
	}
	completed := dateField("completedAt")
	f.where("created_at <= ? AND ("+completed+" IS NULL OR "+completed+" >= ?)", millis(*end), formatTime(millis(*start)))
	return nil
}

// attributes selects the runs that hold every attribute.
func (f *analyticsFilter) attributes(attributes map[string]string) error {
	if len(attributes) > maxAttributeFilters {
		return fmt.Errorf("%w: %d attribute filters, over the limit of %d", worlds.ErrInvalidArgument, len(attributes), maxAttributeFilters)
	}
	for key, value := range attributes {
		if length := len(utf16.Encode([]rune(key))); length < 1 || length > worlds.MaxAttributeKeyLength {
			return fmt.Errorf("%w: attribute key %q must be 1 to %d characters", worlds.ErrInvalidArgument, key, worlds.MaxAttributeKeyLength)
		}
		if len(value) > worlds.MaxAttributeValueBytes {
			return fmt.Errorf("%w: value of attribute %q is over %d bytes", worlds.ErrInvalidArgument, key, worlds.MaxAttributeValueBytes)
		}
		f.where("EXISTS (SELECT 1 FROM json_each(runs.doc, '$.attributes') AS attr WHERE attr.key = ? AND attr.type = 'text' AND attr.value = ?)", key, value)
	}
	return nil
}

// analyticsPage returns pagination with the Workflow SDK's defaults, and
// worlds.ErrInvalidArgument for a limit it refuses.
func analyticsPage(pagination worlds.PaginationOptions, order worlds.SortOrder) (worlds.PaginationOptions, error) {
	pagination = pagination.WithDefaults(order, defaultAnalyticsLimit)
	if pagination.Limit < 1 || pagination.Limit > maxAnalyticsLimit {
		return pagination, fmt.Errorf("%w: Pagination.Limit must be between 1 and %d", worlds.ErrInvalidArgument, maxAnalyticsLimit)
	}
	return pagination, nil
}

// pageOf returns the page of limit values, given one more when there are
// more. Every page that isn't empty has the cursor of its last value.
func pageOf[T any](values []T, limit int, cursor func(T) string) worlds.PaginatedResponse[T] {
	page := worlds.PaginatedResponse[T]{Data: values[:min(limit, len(values))], HasMore: len(values) > limit}
	if len(page.Data) > 0 {
		page.Cursor = cursor(page.Data[len(page.Data)-1])
	}
	return page
}

// dateField is the SQL of a time in a run's document, as its ISO 8601 text.
func dateField(name string) string { return "json_extract(runs.doc, '$." + name + ".value')" }
