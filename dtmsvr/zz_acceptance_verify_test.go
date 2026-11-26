package dtmsvr

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/dtm-labs/dtm/client/dtmcli"
	"github.com/dtm-labs/dtm/client/dtmcli/dtmimp"
	"github.com/dtm-labs/dtm/client/dtmgrpc/dtmgpb"
	"github.com/dtm-labs/dtm/dtmsvr/config"
	"github.com/dtm-labs/dtm/dtmsvr/storage"
	"github.com/dtm-labs/dtm/dtmsvr/storage/boltdb"
	"github.com/dtm-labs/dtm/dtmsvr/storage/registry"
	"github.com/dtm-labs/dtm/dtmutil"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type zzCallStats struct {
	mu    sync.Mutex
	calls map[string]int
}

func newZZCallStats() *zzCallStats {
	return &zzCallStats{calls: map[string]int{}}
}

func (s *zzCallStats) handler(failFirstAction bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("op") + ":" + r.URL.Query().Get("branch_id")
		s.mu.Lock()
		s.calls[key]++
		fail := failFirstAction && r.URL.Query().Get("op") == "action" && r.URL.Query().Get("branch_id") == "01" && s.calls[key] == 1
		s.mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"dtm_result":"FAILURE","message":"business failure"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"dtm_result":"SUCCESS"}`))
	})
}

func (s *zzCallStats) count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[key]
}

func (s *zzCallStats) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, n := range s.calls {
		total += n
	}
	return total
}

func zzSetupBolt(t *testing.T) string {
	t.Helper()
	gin.SetMode(gin.TestMode)
	dir := t.TempDir()
	path := filepath.Join(dir, "zz-dtm.bolt")
	bs, err := boltdb.NewStoreWithPath(path, 0, 10)
	require.NoError(t, err)
	oldDriver := conf.Store.Driver
	oldRetry := conf.RetryInterval
	oldReqTimeout := conf.RequestTimeout
	conf.Store.Driver = config.BoltDb
	conf.RetryInterval = 10
	conf.RequestTimeout = 5
	oldStore := registry.SwapStoreForTest(bs)
	t.Cleanup(func() {
		registry.SetStoreForTest(oldStore)
		conf.Store.Driver = oldDriver
		conf.RetryInterval = oldRetry
		conf.RequestTimeout = oldReqTimeout
		_ = bs.Close()
	})
	return path
}

func zzSagaSteps(n int, base string) []map[string]string {
	steps := make([]map[string]string, n)
	for i := range steps {
		steps[i] = map[string]string{
			"action":     fmt.Sprintf("%s/branch?step=%d", base, i),
			"compensate": fmt.Sprintf("%s/branch?step=%d", base, i),
		}
	}
	return steps
}

func zzCustom(t *testing.T, orders map[int][]int, concurrent bool) string {
	t.Helper()
	b, err := json.Marshal(map[string]interface{}{"orders": orders, "concurrent": concurrent})
	require.NoError(t, err)
	return string(b)
}

func zzNewTrans(gid string, steps []map[string]string, custom string) *TransGlobal {
	now := dtmutil.GetNextTime(-2)
	payloads := make([][]byte, len(steps))
	return &TransGlobal{
		Context: context.Background(),
		TransGlobalStore: storage.TransGlobalStore{
			Gid:              gid,
			TransType:        "saga",
			Steps:            steps,
			BinPayloads:      payloads,
			Status:           dtmcli.StatusSubmitted,
			Protocol:         dtmimp.ProtocolHTTP,
			CustomData:       custom,
			NextCronInterval: 10,
			NextCronTime:     now,
			TransOptions:     dtmcli.TransOptions{WaitResult: true, RequestTimeout: 5},
		},
	}
}

func zzAssertNoIndexGID(t *testing.T, gid string) {
	t.Helper()
	viewer, ok := GetStore().(interface {
		View(func(*bolt.Tx) error) error
	})
	require.True(t, ok)
	err := viewer.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("index"))
		require.NotNil(t, b)
		return b.ForEach(func(k, v []byte) error {
			assert.NotContains(t, string(k), gid)
			assert.NotEqual(t, gid, string(v))
			return nil
		})
	})
	require.NoError(t, err)
}

func TestZZSagaSubmitValidationAcceptance(t *testing.T) {
	zzSetupBolt(t)
	stats := newZZCallStats()
	busi := httptest.NewServer(stats.handler(false))
	defer busi.Close()

	want5 := "saga orders: step 1 depends on step 5, only 3 steps"
	cases := []struct {
		name   string
		orders map[int][]int
		want   string
	}{
		{"out-of-range dependency", map[int][]int{1: {5}}, want5},
		{"negative dependency", map[int][]int{1: {-1}}, "saga orders: step 1 depends on step -1, only 3 steps"},
		{"self dependency", map[int][]int{1: {1}}, ""},
		{"cycle", map[int][]int{0: {1}, 1: {0}}, ""},
	}

	r := gin.New()
	addRoute(r)
	addJrpcRouter(r)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gid := "zz-submit-" + strings.ReplaceAll(tc.name, " ", "-")
			body := map[string]interface{}{
				"gid":         gid,
				"trans_type":  "saga",
				"wait_result": true,
				"steps":       zzSagaSteps(3, busi.URL),
				"custom_data": zzCustom(t, tc.orders, true),
			}
			raw, err := json.Marshal(body)
			require.NoError(t, err)

			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/api/dtmsvr/submit", strings.NewReader(string(raw)))
			req.Header.Set("Content-Type", "application/json")
			r.ServeHTTP(w, req)
			require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			var resp map[string]interface{}
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
			assert.Equal(t, dtmcli.ResultFailure, resp["dtm_result"])
			if tc.want != "" {
				assert.Equal(t, tc.want, resp["message"])
			} else {
				assert.Contains(t, resp["message"], "saga orders:")
			}

			assert.Nil(t, GetStore().FindTransGlobalStore(gid))
			assert.Empty(t, GetStore().FindBranches(gid))
			zzAssertNoIndexGID(t, gid)
		})
	}

	// Same message through gRPC and JSON-RPC.
	gid := "zz-grpc-invalid"
	req := &dtmgpb.DtmRequest{
		Gid:          gid,
		TransType:    "saga",
		CustomedData: zzCustom(t, map[int][]int{1: {5}}, true),
		Steps:        dtmimp.MustMarshalString(zzSagaSteps(3, busi.URL)),
		TransOptions: &dtmgpb.DtmTransOptions{WaitResult: true, RequestTimeout: 5},
	}
	_, err := (&dtmServer{}).Submit(context.Background(), req)
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Aborted, st.Code())
	assert.Equal(t, want5, st.Message())
	assert.Nil(t, GetStore().FindTransGlobalStore(gid))

	jrpcBody := map[string]interface{}{
		"jsonrpc": "2.0", "id": "1", "method": "submit",
		"params": map[string]interface{}{
			"gid": "zz-jrpc-invalid", "trans_type": "saga", "wait_result": true,
			"steps": zzSagaSteps(3, busi.URL), "custom_data": zzCustom(t, map[int][]int{1: {5}}, true),
		},
	}
	raw, _ := json.Marshal(jrpcBody)
	w := httptest.NewRecorder()
	httpReq := httptest.NewRequest(http.MethodPost, "/api/json-rpc", strings.NewReader(string(raw)))
	httpReq.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, httpReq)
	require.Equal(t, http.StatusOK, w.Code)
	var jrpcResp struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &jrpcResp))
	require.NotNil(t, jrpcResp.Error)
	assert.Equal(t, dtmimp.JrpcCodeFailure, jrpcResp.Error.Code)
	assert.Equal(t, want5, jrpcResp.Error.Message)
	assert.Equal(t, 0, stats.total(), "all invalid submissions must not call branches")

	// DAG preserves reverse numeric edge {0:[1]} for concurrent sagas.
	gidDiamond := "zz-diamond"
	tg := zzNewTrans(gidDiamond, zzSagaSteps(4, busi.URL), zzCustom(t, map[int][]int{
		3: {1, 2}, 1: {0}, 2: {0},
	}, true))
	submitResult := svcSubmit(tg)
	assert.Nil(t, submitResult)
	assert.Equal(t, dtmcli.StatusSucceed, GetTransGlobal(gidDiamond).Status)

	// The DAG policy preserves the reverse numeric edge that the comment-only
	// strict rule would reject.
	gidReverse := "zz-reverse-order"
	reverseTrans := zzNewTrans(gidReverse, zzSagaSteps(2, busi.URL), zzCustom(t, map[int][]int{0: {1}}, true))
	assert.Nil(t, svcSubmit(reverseTrans))
	assert.Equal(t, dtmcli.StatusSucceed, GetTransGlobal(gidReverse).Status)

	// gRPC entry accepts two concurrent steps with {1:[0]} even though
	// TransOptions.Concurrent has no protobuf field and remains false.
	gidGrpcOK := "zz-grpc-ok"
	grpcOK := &dtmgpb.DtmRequest{
		Gid: gidGrpcOK, TransType: "saga",
		CustomedData: zzCustom(t, map[int][]int{1: {0}}, true),
		Steps:        dtmimp.MustMarshalString(zzSagaSteps(2, busi.URL)),
		BinPayloads:  [][]byte{nil, nil},
		TransOptions: &dtmgpb.DtmTransOptions{WaitResult: true, RequestTimeout: 5},
	}
	_, err = (&dtmServer{}).Submit(context.Background(), grpcOK)
	assert.NoError(t, err)
	assert.Equal(t, dtmcli.StatusSucceed, GetTransGlobal(gidGrpcOK).Status)

	// Chosen policy: handwritten non-concurrent orders are rejected.
	gidNonCon := "zz-nonconcurrent"
	nonConBody := map[string]interface{}{
		"gid": gidNonCon, "trans_type": "saga", "wait_result": true,
		"steps":       zzSagaSteps(2, busi.URL),
		"custom_data": zzCustom(t, map[int][]int{0: {1}}, false),
	}
	raw, _ = json.Marshal(nonConBody)
	w = httptest.NewRecorder()
	httpReq = httptest.NewRequest(http.MethodPost, "/api/dtmsvr/submit", strings.NewReader(string(raw)))
	httpReq.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, httpReq)
	assert.Equal(t, http.StatusConflict, w.Code)
	assert.Nil(t, GetStore().FindTransGlobalStore(gidNonCon))
}

func TestZZStoredKeyOutOfRangeSequential(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail-%v", fail), func(t *testing.T) {
			zzSetupBolt(t)
			stats := newZZCallStats()
			busi := httptest.NewServer(stats.handler(fail))
			defer busi.Close()

			gid := fmt.Sprintf("zz-legacy-key3-%v", fail)
			tg := zzNewTrans(gid, zzSagaSteps(3, busi.URL), `{"orders":{"3":[0]},"concurrent":false}`)
			branches := tg.getProcessor().GenBranches()
			for i := range branches {
				branches[i].CreateTime = tg.CreateTime
				branches[i].UpdateTime = tg.CreateTime
			}
			require.NoError(t, GetStore().MaySaveNewTrans(&tg.TransGlobalStore, branches))

			gotGID := CronTransOnce()
			assert.Equal(t, gid, gotGID)
			loaded := GetTransGlobal(gid)
			if !fail {
				assert.Equal(t, dtmcli.StatusSucceed, loaded.Status)
			} else {
				assert.Equal(t, dtmcli.StatusFailed, loaded.Status)
				assert.Equal(t, 1, stats.count("compensate:01"))
				assert.Equal(t, 0, stats.count("compensate:02"))
				assert.Equal(t, 0, stats.count("compensate:03"))
			}
		})
	}
}

func TestZZStoredDependencyOutOfRangeFailsWithoutCalls(t *testing.T) {
	zzSetupBolt(t)
	stats := newZZCallStats()
	busi := httptest.NewServer(stats.handler(false))
	defer busi.Close()

	gid := "zz-legacy-dep5"
	tg := zzNewTrans(gid, zzSagaSteps(3, busi.URL), zzCustom(t, map[int][]int{1: {5}}, true))
	branches := tg.getProcessor().GenBranches()
	require.NoError(t, GetStore().MaySaveNewTrans(&tg.TransGlobalStore, branches))

	gotGID := CronTransOnce()
	assert.Equal(t, gid, gotGID)
	loaded := GetTransGlobal(gid)
	assert.Equal(t, dtmcli.StatusFailed, loaded.Status)
	assert.Contains(t, loaded.RollbackReason, "saga orders: step 1 depends on step 5, only 3 steps")
	assert.Equal(t, 0, stats.count("action:01")+stats.count("action:02")+stats.count("action:03"))
	assert.Equal(t, 0, stats.count("compensate:01")+stats.count("compensate:02")+stats.count("compensate:03"))
	zzAssertNoIndexGID(t, gid)
}

func TestZZMalformedCustomDataAndDAGPolicy(t *testing.T) {
	zzSetupBolt(t)
	stats := newZZCallStats()
	busi := httptest.NewServer(stats.handler(false))
	defer busi.Close()
	r := gin.New()
	addRoute(r)

	gid := "zz-malformed-submit"
	body := map[string]interface{}{
		"gid": gid, "trans_type": "saga", "wait_result": true,
		"steps":       zzSagaSteps(2, busi.URL),
		"custom_data": `{"orders":`,
	}
	raw, _ := json.Marshal(body)
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/dtmsvr/submit", strings.NewReader(string(raw)))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	assert.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	assert.Nil(t, GetStore().FindTransGlobalStore(gid))
	assert.Equal(t, 0, stats.total())

	// DAG policy accepts reverse numeric edges and duplicates remain valid.
	assert.NoError(t, ValidateSagaOrders(map[int][]int{0: {1}}, 2))
	assert.NoError(t, ValidateSagaOrders(map[int][]int{1: {0, 0}}, 2))
	err := ValidateSagaOrders(map[int][]int{0: {1}, 1: {0}}, 2)
	require.Error(t, err)
	assert.ErrorIs(t, err, dtmcli.ErrFailure)

	// Old malformed records are diverted to failed without branch calls.
	storedGID := "zz-malformed-stored"
	tg := zzNewTrans(storedGID, zzSagaSteps(2, busi.URL), `{"orders":`)
	branches := tg.getProcessor().GenBranches()
	require.NoError(t, GetStore().MaySaveNewTrans(&tg.TransGlobalStore, branches))
	assert.Equal(t, storedGID, CronTransOnce())
	assert.Equal(t, dtmcli.StatusFailed, GetTransGlobal(storedGID).Status)
	assert.Contains(t, GetTransGlobal(storedGID).RollbackReason, "saga orders: invalid custom data")
	assert.Equal(t, 0, stats.total())
	zzAssertNoIndexGID(t, storedGID)
}
