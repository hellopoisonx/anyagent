package web

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/webproto"
)

func TestUIEndToEndFragmentsAndStatic(t *testing.T) {
	registerTestTool()

	fake := &fakeProvider{
		script: []string{
			toolTurn(),
			textTurn("done from htmx approval"),
			textTurn("routine executed"),
		},
	}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := newWorkerBuses(t)
	srv := httptest.NewServer(New(buses, WithInsecureNoAuth()).Routes())
	defer srv.Close()

	client := &http.Client{Timeout: 10 * time.Second}

	// 1. Index & static assets served directly from embedded frontend/.
	for _, check := range []struct {
		path string
		want string
	}{
		{"/", `hx-get="/ui/agents"`},
		{"/static/htmx.min.js", "htmx"},
		{"/static/app.css", ".app-shell"},
		{"/static/app.js", "/api/agents/"},
	} {
		resp, err := client.Get(srv.URL + check.path)
		if err != nil {
			t.Fatalf("GET %s: %v", check.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", check.path, resp.StatusCode)
		}
		if !strings.Contains(string(body), check.want) {
			t.Fatalf("GET %s missing %q", check.path, check.want)
		}
	}

	// 2. Create bot + workspace via htmx form endpoint (with HTML special chars to assert auto-escaping).
	wsDir := filepath.Join(t.TempDir(), "agent-ws", "nested")
	badWS := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(badWS, []byte("x"), 0o644); err != nil {
		t.Fatalf("write badWS: %v", err)
	}
	badResp, err := client.PostForm(srv.URL+"/ui/agents", url.Values{
		"tenantID":  {"ui-tenant"},
		"adapter":   {"openai"},
		"model":     {"gpt-ui"},
		"workspace": {badWS},
	})
	if err != nil {
		t.Fatalf("POST /ui/agents bad workspace: %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad workspace status = %d, want 400", badResp.StatusCode)
	}

	form := url.Values{
		"tenantID":     {"ui-tenant"},
		"adapter":      {"openai"},
		"model":        {"gpt-ui"},
		"apiKey":       {"test-key"},
		"baseURL":      {provider.URL},
		"role":         {`<script>alert(1)</script> Ops Bot`},
		"workspace":    {wsDir},
		"approvalMode": {"ask"},
	}
	resp, err := client.PostForm(srv.URL+"/ui/agents", form)
	if err != nil {
		t.Fatalf("POST /ui/agents: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /ui/agents status = %d body = %s", resp.StatusCode, string(bodyBytes))
	}
	if info, err := os.Stat(wsDir); err != nil || !info.IsDir() {
		t.Fatalf("workspace dir %q not created: err=%v", wsDir, err)
	}
	if strings.Contains(string(bodyBytes), "<script>alert(1)</script>") {
		t.Fatalf("POST /ui/agents did not HTML-escape role")
	}
	if !strings.Contains(string(bodyBytes), "&lt;script&gt;alert(1)&lt;/script&gt; Ops Bot") {
		t.Fatalf("POST /ui/agents missing escaped display name, got:\n%s", string(bodyBytes))
	}
	if !strings.Contains(string(bodyBytes), `data-agent-workspace="`+wsDir+`"`) {
		t.Fatalf("POST /ui/agents missing workspace attribute, got:\n%s", string(bodyBytes))
	}

	var trigger struct {
		Created struct {
			ID        string `json:"id"`
			Workspace string `json:"workspace"`
		} `json:"agent-created"`
	}
	hxTrigger := resp.Header.Get("HX-Trigger")
	for i := 0; i < len(hxTrigger); i++ {
		if hxTrigger[i] >= 0x80 {
			t.Fatalf("HX-Trigger contains non-ASCII byte %#x: %q", hxTrigger[i], hxTrigger)
		}
	}
	if err := json.Unmarshal([]byte(hxTrigger), &trigger); err != nil || trigger.Created.ID == "" || trigger.Created.Workspace != wsDir {
		t.Fatalf("HX-Trigger = %q, want valid agent-created id and workspace %q", hxTrigger, wsDir)
	}
	agentID := trigger.Created.ID
	t.Cleanup(func() {
		req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/ui/agents/"+agentID, nil)
		if r, err := client.Do(req); err == nil {
			r.Body.Close()
		}
	})
	// 3. Search filter fragment.
	searchResp, err := client.Get(srv.URL + "/ui/agents?q=Ops%20Bot&active=" + agentID)
	if err != nil {
		t.Fatalf("GET /ui/agents?q=: %v", err)
	}
	searchBody, _ := io.ReadAll(searchResp.Body)
	searchResp.Body.Close()
	if !strings.Contains(string(searchBody), `data-agent-id="`+agentID+`"`) || !strings.Contains(string(searchBody), "is-active") {
		t.Fatalf("search fragment missing active agent:\n%s", string(searchBody))
	}

	missResp, err := client.Get(srv.URL + "/ui/agents?q=does-not-exist")
	if err != nil {
		t.Fatalf("GET /ui/agents miss: %v", err)
	}
	missBody, _ := io.ReadAll(missResp.Body)
	missResp.Body.Close()
	if strings.Contains(string(missBody), agentID) {
		t.Fatalf("non-matching search unexpectedly returned agent")
	}

	// 4. Inspector fragment & htmx PATCH approvalMode.
	inspResp, err := client.Get(srv.URL + "/ui/agents/" + agentID + "/inspector?settings=1")
	if err != nil {
		t.Fatalf("GET inspector: %v", err)
	}
	inspBody, _ := io.ReadAll(inspResp.Body)
	inspResp.Body.Close()
	if !strings.Contains(string(inspBody), `hx-patch="/ui/agents/`+agentID+`"`) || !strings.Contains(string(inspBody), wsDir) {
		t.Fatalf("inspector missing hx-patch form or workspace %q:\n%s", wsDir, string(inspBody))
	}

	// 5. Run with approvalMode=ask, resolve pending approval via htmx POST /ui/agents/:id/approvals/:callID.
	runDone := make(chan string, 1)
	go func() {
		r, err := client.Post(srv.URL+"/api/agents/"+agentID+"/runs", "application/json", strings.NewReader(`{"input":"trigger echo"}`))
		if err != nil {
			runDone <- "err:" + err.Error()
			return
		}
		defer r.Body.Close()
		for _, ev := range sseEvents(t, r) {
			if ev["type"] == "done" {
				out, _ := ev["output"].(string)
				runDone <- out
				return
			}
		}
		runDone <- ""
	}()

	// Poll inspector until pending approval card renders.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r, err := client.Get(srv.URL + "/ui/agents/" + agentID + "/inspector")
		if err == nil {
			b, _ := io.ReadAll(r.Body)
			r.Body.Close()
			if strings.Contains(string(b), `hx-post="/ui/agents/`+agentID+`/approvals/call_1"`) {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}

	approveResp, err := client.PostForm(srv.URL+"/ui/agents/"+agentID+"/approvals/call_1", url.Values{
		"approved": {"true"},
		"remember": {"true"},
	})
	if err != nil {
		t.Fatalf("POST ui approval: %v", err)
	}
	approveBody, _ := io.ReadAll(approveResp.Body)
	approveResp.Body.Close()
	if approveResp.StatusCode != http.StatusOK || !strings.Contains(string(approveBody), "Approved (remembered)") {
		t.Fatalf("ui approval status=%d body=%s", approveResp.StatusCode, string(approveBody))
	}

	select {
	case out := <-runDone:
		if out != "done from htmx approval" {
			t.Fatalf("run output = %q, want %q", out, "done from htmx approval")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for approved run to finish")
	}

	// 6. Real backend message history reconstructed from ctxmgr.Track.
	histResp, err := client.Get(srv.URL + "/api/agents/" + agentID + "/messages")
	if err != nil {
		t.Fatalf("GET messages: %v", err)
	}
	var hist webproto.SessionHistoryReply
	if err := json.NewDecoder(histResp.Body).Decode(&hist); err != nil {
		t.Fatalf("decode messages: %v", err)
	}
	histResp.Body.Close()
	if histResp.StatusCode != http.StatusOK || len(hist.Messages) != 2 {
		t.Fatalf("messages status=%d len=%d, want 200 and 2 messages: %+v", histResp.StatusCode, len(hist.Messages), hist.Messages)
	}
	if hist.Messages[0].Role != "user" || hist.Messages[0].Text != "trigger echo" {
		t.Fatalf("msg[0] = %+v, want user 'trigger echo'", hist.Messages[0])
	}
	if hist.Messages[1].Role != "assistant" || hist.Messages[1].Text != "done from htmx approval" || len(hist.Messages[1].Tools) != 1 || hist.Messages[1].Tools[0].Output != "Hello from echo tool." {
		t.Fatalf("msg[1] = %+v, want assistant with echo tool output", hist.Messages[1])
	}

	// 7. Capabilities endpoint returns live registered tools and adapters.
	capsResp, err := client.Get(srv.URL + "/api/capabilities?tenantID=ui-tenant")
	if err != nil {
		t.Fatalf("GET /api/capabilities: %v", err)
	}
	var caps webproto.CapabilitiesReply
	_ = json.NewDecoder(capsResp.Body).Decode(&caps)
	capsResp.Body.Close()
	if capsResp.StatusCode != http.StatusOK || len(caps.Tools) == 0 || len(caps.Adapters) == 0 {
		t.Fatalf("capabilities status=%d caps=%+v", capsResp.StatusCode, caps)
	}
	uiCapsResp, err := client.Get(srv.URL + "/ui/capabilities?tenantID=ui-tenant")
	if err != nil {
		t.Fatalf("GET /ui/capabilities: %v", err)
	}
	uiCapsBody, _ := io.ReadAll(uiCapsResp.Body)
	uiCapsResp.Body.Close()
	if uiCapsResp.StatusCode != http.StatusOK || !strings.Contains(string(uiCapsBody), "echo") || !strings.Contains(string(uiCapsBody), "openai") {
		t.Fatalf("ui capabilities status=%d body=%s", uiCapsResp.StatusCode, string(uiCapsBody))
	}

	// 8. Server-side routines: create via htmx, list via JSON, run via SSE, delete via htmx.
	rtnResp, err := client.PostForm(srv.URL+"/ui/agents/"+agentID+"/routines", url.Values{
		"title":       {"Health Ping"},
		"prompt":      {"check health"},
		"intervalSec": {"0"},
	})
	if err != nil {
		t.Fatalf("POST ui routine: %v", err)
	}
	rtnBody, _ := io.ReadAll(rtnResp.Body)
	rtnResp.Body.Close()
	if rtnResp.StatusCode != http.StatusOK || !strings.Contains(string(rtnBody), "Health Ping") {
		t.Fatalf("POST ui routine status=%d body=%s", rtnResp.StatusCode, string(rtnBody))
	}

	listRtnResp, err := client.Get(srv.URL + "/api/agents/" + agentID + "/routines")
	if err != nil {
		t.Fatalf("GET routines: %v", err)
	}
	var routines []webproto.Routine
	_ = json.NewDecoder(listRtnResp.Body).Decode(&routines)
	listRtnResp.Body.Close()
	if len(routines) != 1 || routines[0].Title != "Health Ping" {
		t.Fatalf("routines = %+v, want 1 Health Ping", routines)
	}
	routineID := routines[0].ID

	runRtnResp, err := client.Post(srv.URL+"/api/agents/"+agentID+"/routines/"+routineID+"/run", "application/json", nil)
	if err != nil {
		t.Fatalf("POST run routine: %v", err)
	}
	rtnEvents := sseEvents(t, runRtnResp)
	runRtnResp.Body.Close()
	var rtnOut string
	for _, ev := range rtnEvents {
		if ev["type"] == "done" {
			rtnOut, _ = ev["output"].(string)
		}
	}
	if rtnOut != "routine executed" {
		t.Fatalf("routine run output = %q, want %q", rtnOut, "routine executed")
	}

	delRtnReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/ui/agents/"+agentID+"/routines/"+routineID, nil)
	delRtnResp, err := client.Do(delRtnReq)
	if err != nil {
		t.Fatalf("DELETE ui routine: %v", err)
	}
	delRtnBody, _ := io.ReadAll(delRtnResp.Body)
	delRtnResp.Body.Close()
	if delRtnResp.StatusCode != http.StatusOK || strings.Contains(string(delRtnBody), "Health Ping") {
		t.Fatalf("DELETE ui routine status=%d body=%s", delRtnResp.StatusCode, string(delRtnBody))
	}

	// 9. PATCH approvalMode via htmx endpoint (and verify real budget + remembered tools render).
	patchReq, _ := http.NewRequest(http.MethodPatch, srv.URL+"/ui/agents/"+agentID, strings.NewReader("approvalMode=yolo"))
	patchReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	patchResp, err := client.Do(patchReq)
	if err != nil {
		t.Fatalf("PATCH /ui/agents: %v", err)
	}
	patchBody, _ := io.ReadAll(patchResp.Body)
	patchResp.Body.Close()
	if patchResp.StatusCode != http.StatusOK ||
		!strings.Contains(string(patchBody), `<option value="yolo" selected>yolo</option>`) ||
		!strings.Contains(string(patchBody), "0 tok (unlimited)") ||
		!strings.Contains(string(patchBody), "<code>echo</code>") {
		t.Fatalf("PATCH status=%d body=%s", patchResp.StatusCode, string(patchBody))
	}

	// 10. DELETE via htmx endpoint.
	delReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/ui/agents/"+agentID, nil)
	delResp, err := client.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE /ui/agents: %v", err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK || !strings.Contains(delResp.Header.Get("HX-Trigger"), `"agent-deleted"`) {
		t.Fatalf("DELETE status=%d HX-Trigger=%q", delResp.StatusCode, delResp.Header.Get("HX-Trigger"))
	}
}
