//go:build taskprocess
// +build taskprocess
// go build -tags taskprocess -o taskprocess TaskProcess.go
package main

import (
	"reflect"
	"testing"
)

// Unit tests for the TaskProcess operators/helpers (built with tag taskprocess).

// TestFilterOpProcess covers pass/drop behavior and case sensitivity.
func TestFilterOpProcess(t *testing.T) {
	op := filterOp{pattern: "STOP"}

	// Table of lines that should pass or drop.
	tests := []struct {
		name string
		line string
		want []string
	}{
		{name: "contains pattern", line: "123,STOP,SIGN", want: []string{"123,STOP,SIGN"}},
		{name: "does not contain pattern", line: "124,SPEED LIMIT", want: nil},
		{name: "case sensitive", line: "125,stop,lowercase", want: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Logf("input line: %q", tt.line)
			got, err := op.Process(tt.line)
			if err != nil {
				t.Fatalf("Process returned error: %v", err)
			}
			t.Logf("output: %#v", got)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("Process(%q) = %#v, want %#v", tt.line, got, tt.want)
			}
		})
	}
}

// TestTransformOpProcess exercises field selection and delimiter handling.
func TestTransformOpProcess(t *testing.T) {
	op := transformOp{indices: []int{1, 3}, del: ","}

	// Table of CSV inputs and expected selections.
	tests := []struct {
		name string
		line string
		want []string
	}{
		{name: "basic transform 1", line: "123,STOP,SIGN,TX", want: []string{"123,SIGN"}},
		{name: "basic transform 2", line: "124,SPEED LIMIT 40,PLATE,TX", want: []string{"124,PLATE"}},
		{name: "too few fields drops tuple", line: "999,ONLY_TWO_FIELDS", want: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Logf("input line: %q", tt.line)
			got, err := op.Process(tt.line)
			if err != nil {
				t.Fatalf("Process returned error: %v", err)
			}
			t.Logf("output: %#v", got)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("Process(%q) = %#v, want %#v", tt.line, got, tt.want)
			}
		})
	}

	// Verify alternate delimiter usage.
	t.Run("respects different delimiter", func(t *testing.T) {
		semicolon := transformOp{indices: []int{1, 2}, del: ";"}
		t.Logf("input line: %q", "A;B;C")
		got, err := semicolon.Process("A;B;C")
		if err != nil {
			t.Fatalf("Process returned error: %v", err)
		}
		want := []string{"A;B"}
		t.Logf("output: %#v", got)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Process with ; delim = %#v, want %#v", got, want)
		}
	})
}

// TestAggregateOpProcess checks cumulative counts and empty-key behavior.
func TestAggregateOpProcess(t *testing.T) {
	agg := newAggregateOp(2, ",")

	// Sequential inputs to confirm stateful counting.
	inputs := []string{
		"123,STOP,SIGN,TX",
		"124,SPEED LIMIT 40,PLATE,TX",
		"125,STOP,SIGN,CA",
		"126,YIELD,SIGN,TX",
	}
	want := [][]string{
		{"STOP,1"},
		{"SPEED LIMIT 40,1"},
		{"STOP,2"},
		{"YIELD,1"},
	}

	for i, line := range inputs {
		t.Logf("input line: %q", line)
		got, err := agg.Process(line)
		if err != nil {
			t.Fatalf("Process(%q) returned error: %v", line, err)
		}
		t.Logf("output: %#v", got)
		if !reflect.DeepEqual(got, want[i]) {
			t.Fatalf("Process(%q) = %#v, want %#v", line, got, want[i])
		}
	}

	// Missing key field should aggregate under empty-string key per spec.
	t.Run("missing key field aggregates under empty key", func(t *testing.T) {
		agg2 := newAggregateOp(3, ",")
		t.Logf("input line: %q", "only,two")
		got, err := agg2.Process("only,two")
		if err != nil {
			t.Fatalf("Process returned error: %v", err)
		}
		want := []string{",1"}
		t.Logf("output: %#v", got)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("expected aggregation on empty key, got %#v want %#v", got, want)
		}
	})
}

// TestParseIndices validates success/error cases for CLI field parsing.
func TestParseIndices(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    []int
		wantErr bool
	}{
		{name: "valid simple", input: "1,3,5", want: []int{1, 3, 5}},
		{name: "valid with spaces", input: " 2 , 4 ", want: []int{2, 4}},
		{name: "zero invalid", input: "0", wantErr: true},
		{name: "negative invalid", input: "-1", wantErr: true},
		{name: "non integer invalid", input: "foo", wantErr: true},
		{name: "empty invalid", input: "", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseIndices(tt.input)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseIndices(%q) expected error, got none", tt.input)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseIndices(%q) returned error: %v", tt.input, err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("parseIndices(%q) = %#v, want %#v", tt.input, got, tt.want)
			}
		})
	}
}

// TestBuildOperator_Filter ensures filter CLI args construct the right operator.
func TestBuildOperator_Filter(t *testing.T) {
	op, err := buildOperator([]string{"filter", "-pattern", "STOP"})
	if err != nil {
		t.Fatalf("buildOperator returned error: %v", err)
	}
	filt, ok := op.(filterOp)
	if !ok {
		t.Fatalf("expected filterOp, got %T", op)
	}
	if filt.pattern != "STOP" {
		t.Fatalf("filterOp.pattern = %q, want %q", filt.pattern, "STOP")
	}
}

// TestBuildOperator_Transform ensures transform CLI args produce correct config.
func TestBuildOperator_Transform(t *testing.T) {
	op, err := buildOperator([]string{"transform", "-fields", "1,3", "-delim", ","})
	if err != nil {
		t.Fatalf("buildOperator returned error: %v", err)
	}
	tr, ok := op.(transformOp)
	if !ok {
		t.Fatalf("expected transformOp, got %T", op)
	}
	if !reflect.DeepEqual(tr.indices, []int{1, 3}) || tr.del != "," {
		t.Fatalf("transformOp config = %+v, want indices [1 3] delim ,", tr)
	}
}

// TestBuildOperator_Aggregate ensures aggregate CLI args produce correct config and output.
func TestBuildOperator_Aggregate(t *testing.T) {
	op, err := buildOperator([]string{"aggregate", "-key", "2", "-delim", ","})
	if err != nil {
		t.Fatalf("buildOperator returned error: %v", err)
	}
	agg, ok := op.(aggregateOp)
	if !ok {
		t.Fatalf("expected aggregateOp, got %T", op)
	}
	// Verify configuration via a call.
	out, err := agg.Process("A,B,C")
	if err != nil {
		t.Fatalf("Process returned error: %v", err)
	}
	want := []string{"B,1"}
	if !reflect.DeepEqual(out, want) {
		t.Fatalf("Process output = %#v, want %#v", out, want)
	}
}

// TestBuildOperator_Errors ensures invalid CLI inputs are rejected.
func TestBuildOperator_Errors(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "missing operator", args: []string{}},
		{name: "unknown operator", args: []string{"foo"}},
		{name: "transform missing fields", args: []string{"transform"}},
		{name: "transform invalid fields", args: []string{"transform", "-fields", "abc"}},
		{name: "aggregate key zero", args: []string{"aggregate", "-key", "0"}},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := buildOperator(tt.args); err == nil {
				t.Fatalf("expected error for args %v, got none", tt.args)
			}
		})
	}
}

// TestBuildOperator_EndToEndFilter runs multiple inputs through a built filter.
func TestBuildOperator_EndToEndFilter(t *testing.T) {
	op, err := buildOperator([]string{"filter", "-pattern", "STOP"})
	if err != nil {
		t.Fatalf("buildOperator returned error: %v", err)
	}

	lines := []string{
		"123,STOP,SIGN",
		"124,SPEED",
		"125,STOP,AGAIN",
	}
	var got []string
	for _, l := range lines {
		t.Logf("input line: %q", l)
		out, err := op.Process(l)
		if err != nil {
			t.Fatalf("Process returned error: %v", err)
		}
		t.Logf("output: %#v", out)
		got = append(got, out...)
	}

	want := []string{"123,STOP,SIGN", "125,STOP,AGAIN"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("filter outputs = %#v, want %#v", got, want)
	}
}

// TestBuildOperator_EndToEndTransform runs multiple inputs through a built transform.
func TestBuildOperator_EndToEndTransform(t *testing.T) {
	op, err := buildOperator([]string{"transform", "-fields", "1,2", "-delim", ";"})
	if err != nil {
		t.Fatalf("buildOperator returned error: %v", err)
	}

	lines := []string{"A;B;C", "X;Y;Z"}
	var got []string
	for _, l := range lines {
		t.Logf("input line: %q", l)
		out, err := op.Process(l)
		if err != nil {
			t.Fatalf("Process returned error: %v", err)
		}
		t.Logf("output: %#v", out)
		got = append(got, out...)
	}

	want := []string{"A;B", "X;Y"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("transform outputs = %#v, want %#v", got, want)
	}
}
