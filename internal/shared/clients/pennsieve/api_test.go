package pennsieve

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

const testDataset = "N:dataset:target"

func ptr(s string) *string { return &s }

func viewServer(t *testing.T, pages map[int]string, status int) (*Client, *[]string) {
	t.Helper()
	var requests []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.RequestURI())
		if got, want := r.Header.Get("Authorization"), "Callback workflow-service:run-1:tok"; got != want {
			t.Errorf("got Authorization %q, want %q", got, want)
		}
		if status != 0 {
			http.Error(w, "not found", status)
			return
		}
		var offset int
		fmt.Sscanf(r.URL.Query().Get("offset"), "%d", &offset)
		fmt.Fprint(w, pages[offset])
	}))
	t.Cleanup(srv.Close)
	return NewClient(srv.URL, "run-1", "tok"), &requests
}

func entry(pkg, dataset string) string {
	return fmt.Sprintf(`{"packageId":%q,"datasetId":%q,"sourceType":"workspace"}`, pkg, dataset)
}

func viewRun(viewID string) *ExecutionRunDetail {
	return &ExecutionRunDetail{DataSources: map[string]DataSourceInput{
		"input-data": {Kind: DataSourceKindViewVersion, ViewID: viewID, ViewVersion: 1},
	}}
}

func TestResolvePackageIDsKeepsListedPackages(t *testing.T) {
	c := NewClient("http://unused", "run-1", "tok")
	run := &ExecutionRunDetail{DataSources: map[string]DataSourceInput{
		"a": {PackageIDs: []string{"N:package:1", "N:package:2"}},
		"b": {Kind: "packages", PackageIDs: []string{"N:package:2", "N:package:3"}},
	}}

	got, err := c.ResolvePackageIDs(context.Background(), run, testDataset)
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
	want := []string{"N:package:1", "N:package:2", "N:package:3"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestResolvePackageIDsReadsViewEntriesOfTheTargetDataset(t *testing.T) {
	page := `{"totalCount":4,"offset":0,"limit":1000,"entries":[` +
		entry("N:package:1", testDataset) + `,` +
		entry("N:package:other", "N:dataset:other") + `,` +
		`{"sourceType":"view","datasetId":"` + testDataset + `"},` +
		entry("N:package:1", testDataset) + `]}`
	c, requests := viewServer(t, map[int]string{0: page}, 0)

	got, err := c.ResolvePackageIDs(context.Background(), viewRun("view-1"), testDataset)
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
	if want := []string{"N:package:1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	wantReq := "/views/runs/run-1/view-1/versions/1/entries?offset=0&limit=1000"
	if len(*requests) != 1 || (*requests)[0] != wantReq {
		t.Errorf("got requests %v, want [%s]", *requests, wantReq)
	}
}

func TestGetViewEntriesFollowsPages(t *testing.T) {
	c, requests := viewServer(t, map[int]string{
		0: `{"totalCount":3,"entries":[` + entry("N:package:1", testDataset) + `,` + entry("N:package:2", testDataset) + `]}`,
		2: `{"totalCount":3,"entries":[` + entry("N:package:3", testDataset) + `]}`,
	}, 0)

	got, err := c.GetViewEntries(context.Background(), "view-1", 1)
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
	if len(got) != 3 {
		t.Errorf("got %d entries, want 3", len(got))
	}
	if len(*requests) != 2 {
		t.Errorf("got %d requests, want 2", len(*requests))
	}
}

func TestGetViewEntriesStopsOnAnEmptyPage(t *testing.T) {
	c, requests := viewServer(t, map[int]string{0: `{"totalCount":5,"entries":[]}`}, 0)

	got, err := c.GetViewEntries(context.Background(), "view-1", 1)
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
	if len(got) != 0 || len(*requests) != 1 {
		t.Errorf("got %d entries in %d requests, want 0 in 1", len(got), len(*requests))
	}
}

func TestResolvePackageIDsMergesPackagesAndViewSources(t *testing.T) {
	page := `{"totalCount":1,"entries":[` + entry("N:package:v", testDataset) + `]}`
	c, _ := viewServer(t, map[int]string{0: page}, 0)
	run := viewRun("view-1")
	run.DataSources["files"] = DataSourceInput{PackageIDs: []string{"N:package:f"}}

	got, err := c.ResolvePackageIDs(context.Background(), run, testDataset)
	if err != nil {
		t.Fatalf("got error %v, want nil", err)
	}
	want := []string{"N:package:f", "N:package:v"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestResolvePackageIDsRejectsAViewWithNoPackageOfTheDataset(t *testing.T) {
	page := `{"totalCount":1,"entries":[` + entry("N:package:o", "N:dataset:other") + `]}`
	c, _ := viewServer(t, map[int]string{0: page}, 0)

	_, err := c.ResolvePackageIDs(context.Background(), viewRun("view-1"), testDataset)
	if err == nil || !strings.Contains(err.Error(), "none is a package of dataset "+testDataset) {
		t.Errorf("got error %v, want one naming the dataset", err)
	}
}

func TestResolvePackageIDsReportsAViewTheRunCannotRead(t *testing.T) {
	c, _ := viewServer(t, nil, http.StatusNotFound)

	_, err := c.ResolvePackageIDs(context.Background(), viewRun("view-1"), testDataset)
	if err == nil || !strings.Contains(err.Error(), "HTTP 404") {
		t.Errorf("got error %v, want one with HTTP 404", err)
	}
}

func TestResolvePackageIDsRejectsARunWithoutSourcesOrPackages(t *testing.T) {
	c := NewClient("http://unused", "run-1", "tok")
	for name, run := range map[string]*ExecutionRunDetail{
		"no data sources": {},
		"empty source":    {DataSources: map[string]DataSourceInput{"a": {}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := c.ResolvePackageIDs(context.Background(), run, testDataset); err == nil {
				t.Error("got nil error, want one")
			}
		})
	}
}
