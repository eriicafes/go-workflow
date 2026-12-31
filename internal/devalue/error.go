package devalue

import (
	"fmt"

	"github.com/eriicafes/go-workflow/internal/sdkerror"
)

// encodeError returns the node of err, recorded with sdkerror.
func encodeError(err error) (any, error) {
	return errorNode(sdkerror.New(err))
}

// errorNode returns the node of an Error, its properties in the order the
// SDK writes them: a DOMException's name follows its message.
func errorNode(e *sdkerror.Error) (any, error) {
	object := &Object{}
	if e.Name != "" && e.Type != "DOMException" {
		object.Set("name", e.Name)
	}
	object.Set("message", e.Message)
	if e.Name != "" && e.Type == "DOMException" {
		object.Set("name", e.Name)
	}
	if e.Stack != nil {
		object.Set("stack", *e.Stack)
	} else {
		object.Set("stack", Undefined{})
	}
	if e.Cause != nil {
		cause, err := errorNode(e.Cause)
		if err != nil {
			return nil, err
		}
		object.Set("cause", cause)
	}
	for _, field := range e.Fields {
		value := field.Node
		if value == nil {
			var err error
			if value, err = JSONNode(field.Value); err != nil {
				return nil, err
			}
		}
		object.Set(field.Name, value)
	}
	typ := e.Type
	if typ == "" {
		typ = "Error"
	}
	return Typed{typ, object}, nil
}

// decodeError returns the error node records, as an *sdkerror.Error.
func (d *decoder) decodeError(node any) (error, error) {
	return d.errorOf(node)
}

// errorOf reads an Error node and the Errors of its causes. A cause that is
// not an Error, and properties other than the name, message, stack and
// cause, are kept as fields holding their nodes, so the error is written
// back as it was read.
func (d *decoder) errorOf(node any) (*sdkerror.Error, error) {
	typed, ok := node.(Typed)
	if !ok || !sdkerror.IsType(typed.Type) {
		return nil, fmt.Errorf("%w: cannot decode %s as an error", ErrInvalid, NodeKind(node))
	}
	object, ok := typed.Value.(*Object)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not an object", ErrInvalid, typed.Type)
	}
	value := &sdkerror.Error{Type: typed.Type}
	for index, key := range object.keys {
		property := object.values[index]
		_, undefined := property.(Undefined)
		switch key {
		case "name", "message", "stack":
			text, _ := property.(string)
			switch {
			case undefined:
			case key == "name":
				value.Name = text
			case key == "message":
				value.Message = text
			default:
				value.Stack = &text
			}
			continue
		case "cause":
			// A cause that is an Error continues the chain.
			if typed, ok := property.(Typed); ok && sdkerror.IsType(typed.Type) {
				cause, err := d.errorOf(property)
				if err != nil {
					return nil, err
				}
				value.Cause = cause
				continue
			}
		}
		field := sdkerror.Field{Name: key, Node: property}
		if !undefined {
			if data, err := d.nodeJSON(property); err == nil {
				field.Value = data
			}
		}
		value.Fields = append(value.Fields, field)
	}
	return value, nil
}
