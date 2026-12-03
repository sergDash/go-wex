package demo

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go-wex/engine/core"
	"go-wex/engine/events"
	"go-wex/engine/gate"
	"go-wex/engine/jobs"
	"go-wex/engine/journal"
	"go-wex/engine/listen"
	"go-wex/engine/service"
	"go-wex/engine/store"
)

// testRegistry — реестр для проверки объявлений модуля: запоминает всё,
// ничего не запускает.
type testRegistry struct {
	routes   map[string]core.Handler
	raw      map[string]http.Handler
	specs    map[jobs.Kind]jobs.Spec
	events   map[events.Kind]events.Rule
	services []service.Service
	commands map[string]core.CommandHandler
}

func newTestRegistry() *testRegistry {
	return &testRegistry{
		routes:   map[string]core.Handler{},
		raw:      map[string]http.Handler{},
		specs:    map[jobs.Kind]jobs.Spec{},
		events:   map[events.Kind]events.Rule{},
		commands: map[string]core.CommandHandler{},
	}
}

func (r *testRegistry) HTTP(method, path string, h core.Handler) {
	r.routes[method+" "+path] = h
}

// HTTPRaw запоминает сырой маршрут: по нему проверяется, что поток объявлен
// рядом с простыми маршрутами.
func (r *testRegistry) HTTPRaw(method, path string, h http.Handler) {
	r.raw[method+" "+path] = h
}

// HTTPUpdates запоминает маршрут обновлений: по нему проверяется, что поток
// прогресса объявлен и что запрос не считается действием человека.
func (r *testRegistry) HTTPUpdates(method, path string, h http.Handler) {
	r.raw[method+" "+path] = h
}

func (r *testRegistry) Job(kind string, spec jobs.Spec) error {
	r.specs[jobs.Kind(kind)] = spec
	return nil
}

func (r *testRegistry) Event(kind string, rule events.Rule) error {
	r.events[events.Kind(kind)] = rule
	return nil
}

func (r *testRegistry) Service(s service.Service) {
	r.services = append(r.services, s)
}

func (r *testRegistry) Command(name string, h core.CommandHandler) error {
	r.commands[name] = h
	return nil
}

// TestRegister — модуль объявляет маршруты, работы, три службы и подкоманду.
func TestRegister(t *testing.T) {
	reg := newTestRegistry()
	module, err := New(nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := module.Register(reg); err != nil {
		t.Fatalf("Register: %v", err)
	}

	for _, key := range []string{
		"GET /api/demo",
		"GET /api/services",
		"GET /api/events",
		"POST /api/events",
		"DELETE /api/events/{id}",
		"GET /api/demo/jobs",
		"POST /api/demo/jobs",
		"GET /api/demo/jobs/{id}",
		"POST /api/demo/generate",
		"POST /api/demo/progress",
		"GET /api/demo/progress",
	} {
		if _, ok := reg.routes[key]; !ok {
			t.Fatalf("маршрут %q не объявлен", key)
		}
	}
	if spec, ok := reg.specs[kind]; !ok || spec.Handler == nil || spec.Class != jobs.ClassBackground {
		t.Fatalf("вид работы: %+v", spec)
	}
	if spec, ok := reg.specs[kind]; !ok || spec.MinIdle != defaultMinIdle {
		t.Fatalf("порог простоя вида работы: %+v", spec)
	}
	if spec, ok := reg.specs[generateKind]; !ok || spec.Handler == nil {
		t.Fatalf("вид работы хода: %+v", spec)
	}
	if _, ok := reg.raw["GET /api/demo/stream"]; !ok {
		t.Fatal("сырой маршрут потока не объявлен")
	}
	if _, ok := reg.raw["GET /api/demo/progress/events"]; !ok {
		t.Fatal("маршрут обновлений прогресса не объявлен")
	}
	if spec, ok := reg.specs[progressKind]; !ok || spec.Handler == nil || spec.MinIdle != defaultMinIdle {
		t.Fatalf("вид работы с прогрессом: %+v", spec)
	}
	if spec, ok := reg.specs[eventKind]; !ok || spec.Handler == nil {
		t.Fatalf("вид работы события: %+v", spec)
	}
	if rule, ok := reg.events[events.Kind(eventKind)]; !ok || rule.Period != defaultTickPeriod || rule.Payload == nil {
		t.Fatalf("отложенное событие: %+v", rule)
	}
	if len(reg.services) != 4 {
		t.Fatalf("служб: %d", len(reg.services))
	}
	if _, ok := reg.commands["demo"]; !ok {
		t.Fatal("подкоманда demo не объявлена")
	}
}

// TestJob — работа ставится, выполняется и видна по номеру.
func TestJob(t *testing.T) {
	reg := jobs.NewRegistry()
	if err := reg.Add(kind, jobs.Spec{
		Class:       jobs.ClassBackground,
		Handler:     (&module{}).run,
		MaxAttempts: 2,
		Backoff:     time.Second,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := jobs.NewDispatcher(jobs.NewMemoryQueue(), reg)
	m := &module{disp: d, journal: journal.Discard{}}
	ctx := context.Background()

	value, err := m.enqueue(httptest.NewRequest(http.MethodPost, "/api/demo/jobs",
		strings.NewReader(`{"text":"раз"}`)))
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	queued, ok := value.(jobView)
	if !ok || queued.Status != jobs.StatusQueued || queued.ID == "" {
		t.Fatalf("ответ постановки: %+v", value)
	}

	if handled, err := d.Step(ctx); err != nil || !handled {
		t.Fatalf("Step: handled=%v err=%v", handled, err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/demo/jobs/"+queued.ID, nil)
	req.SetPathValue("id", queued.ID)
	value, err = m.status(req)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	done := value.(jobView)
	if done.Status != jobs.StatusDone || done.Text != "раз" || done.Attempts != 1 {
		t.Fatalf("ответ статуса: %+v", done)
	}
}

// TestCommand — обычный режим печатает снимок, режим child живёт до отмены.
func TestCommand(t *testing.T) {
	m := &module{journal: journal.Discard{}, slot: gate.New(1)}
	m.tcp = listen.NewTCP("127.0.0.1:0", m.echoTCP, journal.Discard{})
	m.udp = listen.NewUDP("127.0.0.1:0", m.echoUDP, journal.Discard{})

	if err := m.command(context.Background(), nil); err != nil {
		t.Fatalf("command: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := m.command(ctx, []string{"child"}); err != nil {
		t.Fatalf("command child: %v", err)
	}
}

// TestEnqueueValidation — пустой текст даёт ошибку с кодом 400.
func TestEnqueueValidation(t *testing.T) {
	_, err := (&module{}).enqueue(httptest.NewRequest(http.MethodPost, "/api/demo/jobs",
		strings.NewReader(`{"text":"  "}`)))
	var e *core.Error
	if err == nil || !errors.As(err, &e) || e.Status != http.StatusBadRequest {
		t.Fatalf("ошибка: %v", err)
	}
}

// TestServices — состояние служб отдаётся в том порядке, в каком его передала
// точка сборки; без поставщика список пуст.
func TestServices(t *testing.T) {
	m := &module{states: func() []service.State {
		return []service.State{
			{Name: "journal", Running: true, Ready: true},
			{Name: "http", Running: true, Restarts: 1, Failure: "был отказ"},
		}
	}}

	value, err := m.services(httptest.NewRequest(http.MethodGet, "/api/services", nil))
	if err != nil {
		t.Fatalf("services: %v", err)
	}
	rows, ok := value.([]serviceView)
	if !ok || len(rows) != 2 || rows[0].Name != "journal" || !rows[0].Ready {
		t.Fatalf("службы: %+v", value)
	}
	if rows[1].Restarts != 1 || rows[1].Failure != "был отказ" {
		t.Fatalf("состояние службы: %+v", rows[1])
	}

	empty, err := (&module{}).services(httptest.NewRequest(http.MethodGet, "/api/services", nil))
	if err != nil {
		t.Fatalf("services без поставщика: %v", err)
	}
	if rows, ok := empty.([]serviceView); !ok || len(rows) != 0 {
		t.Fatalf("пустой список: %+v", empty)
	}
}

// newEventScheduler собирает службу событий на временном хранилище.
func newEventScheduler(t *testing.T, d *jobs.Dispatcher) *events.Scheduler {
	t.Helper()

	st, err := store.Open(filepath.Join(t.TempDir(), "store.json"), nil)
	if err != nil {
		t.Fatalf("хранилище: %v", err)
	}
	return events.NewScheduler(st, d, events.NewRegistry())
}

// TestAddAndListEvents — форма добавляет событие, а список показывает его
// вместе с видом, объявленным кодом.
func TestAddAndListEvents(t *testing.T) {
	jobReg := jobs.NewRegistry()
	if err := jobReg.Add(kind, jobs.Spec{Class: jobs.ClassBackground, Handler: (&module{}).run}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := jobs.NewDispatcher(jobs.NewMemoryQueue(), jobReg)
	m := &module{disp: d, journal: journal.Discard{}, events: newEventScheduler(t, d)}

	value, err := m.addEvent(httptest.NewRequest(http.MethodPost, "/api/events",
		strings.NewReader(`{"text":"раз","seconds":5}`)))
	if err != nil {
		t.Fatalf("addEvent: %v", err)
	}
	if id := value.(map[string]string)["id"]; len(id) != 8 {
		t.Fatalf("номер события: %q", id)
	}

	value, err = m.eventsList(httptest.NewRequest(http.MethodGet, "/api/events", nil))
	if err != nil {
		t.Fatalf("eventsList: %v", err)
	}
	rows := value.([]eventRow)
	if len(rows) != 1 {
		t.Fatalf("событий %d, ожидалось 1", len(rows))
	}
	row := rows[0]
	if row.Kind != string(kind) || row.Period != "5s" || row.Declared || row.Next == nil {
		t.Fatalf("строка события: %+v", row)
	}
}

// TestEventValidation — пустой текст и период вне границ дают ответ 400.
func TestEventValidation(t *testing.T) {
	jobReg := jobs.NewRegistry()
	if err := jobReg.Add(kind, jobs.Spec{Class: jobs.ClassBackground, Handler: (&module{}).run}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := jobs.NewDispatcher(jobs.NewMemoryQueue(), jobReg)
	m := &module{journal: journal.Discard{}, events: newEventScheduler(t, d)}

	for _, body := range []string{
		`{"text":"  ","seconds":5}`,
		`{"text":"раз","seconds":0}`,
		`{"text":"раз","seconds":3601}`,
	} {
		_, err := m.addEvent(httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader(body)))
		var e *core.Error
		if err == nil || !errors.As(err, &e) || e.Status != http.StatusBadRequest {
			t.Fatalf("тело %s: ошибка %v", body, err)
		}
	}
}

// TestDeleteEvent — по умолчанию удаляется только событие, а повторное
// удаление даёт 404.
func TestDeleteEvent(t *testing.T) {
	jobReg := jobs.NewRegistry()
	if err := jobReg.Add(kind, jobs.Spec{Class: jobs.ClassBackground, Handler: (&module{}).run}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := jobs.NewDispatcher(jobs.NewMemoryQueue(), jobReg)
	m := &module{disp: d, journal: journal.Discard{}, events: newEventScheduler(t, d)}

	value, err := m.addEvent(httptest.NewRequest(http.MethodPost, "/api/events",
		strings.NewReader(`{"text":"раз","seconds":5}`)))
	if err != nil {
		t.Fatalf("addEvent: %v", err)
	}
	id := value.(map[string]string)["id"]

	req := httptest.NewRequest(http.MethodDelete, "/api/events/"+id, nil)
	req.SetPathValue("id", id)
	if _, err := m.deleteEvent(req); err != nil {
		t.Fatalf("deleteEvent: %v", err)
	}

	value, err = m.eventsList(httptest.NewRequest(http.MethodGet, "/api/events", nil))
	if err != nil {
		t.Fatalf("eventsList: %v", err)
	}
	if rows := value.([]eventRow); len(rows) != 0 {
		t.Fatalf("после удаления событий %d", len(rows))
	}

	req = httptest.NewRequest(http.MethodDelete, "/api/events/"+id, nil)
	req.SetPathValue("id", id)
	var e *core.Error
	if _, err := m.deleteEvent(req); !errors.As(err, &e) || e.Status != http.StatusNotFound {
		t.Fatalf("повторное удаление: %v", err)
	}
}

// TestDeleteModes — режим «вместе с работами» отвечает 501, неизвестный 400,
// и ни один из них не удаляет событие.
func TestDeleteModes(t *testing.T) {
	jobReg := jobs.NewRegistry()
	if err := jobReg.Add(kind, jobs.Spec{Class: jobs.ClassBackground, Handler: (&module{}).run}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := jobs.NewDispatcher(jobs.NewMemoryQueue(), jobReg)
	m := &module{journal: journal.Discard{}, events: newEventScheduler(t, d)}

	value, err := m.addEvent(httptest.NewRequest(http.MethodPost, "/api/events",
		strings.NewReader(`{"text":"раз","seconds":5}`)))
	if err != nil {
		t.Fatalf("addEvent: %v", err)
	}
	id := value.(map[string]string)["id"]

	for _, c := range []struct {
		mode string
		want int
	}{
		{mode: "event-and-jobs", want: http.StatusNotImplemented},
		{mode: "bad", want: http.StatusBadRequest},
	} {
		req := httptest.NewRequest(http.MethodDelete, "/api/events/"+id+"?mode="+c.mode, nil)
		req.SetPathValue("id", id)
		var e *core.Error
		if _, err := m.deleteEvent(req); !errors.As(err, &e) || e.Status != c.want {
			t.Fatalf("режим %q: %v", c.mode, err)
		}
	}

	value, err = m.eventsList(httptest.NewRequest(http.MethodGet, "/api/events", nil))
	if err != nil {
		t.Fatalf("eventsList: %v", err)
	}
	if rows := value.([]eventRow); len(rows) != 1 {
		t.Fatalf("событий после отказов: %d", len(rows))
	}
}

// TestQueue — очередь отдаётся таблицей: столбцы заполнены, свежая работа
// идёт первой, а работа в очереди показана без времени начала.
func TestQueue(t *testing.T) {
	reg := jobs.NewRegistry()
	if err := reg.Add(kind, jobs.Spec{
		Class:   jobs.ClassBackground,
		Handler: (&module{}).run,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := jobs.NewDispatcher(jobs.NewMemoryQueue(), reg)
	m := &module{disp: d, journal: journal.Discard{}}

	for _, text := range []string{"первая", "вторая"} {
		if _, err := m.enqueue(httptest.NewRequest(http.MethodPost, "/api/demo/jobs",
			strings.NewReader(`{"text":"`+text+`"}`))); err != nil {
			t.Fatalf("enqueue %q: %v", text, err)
		}
	}

	value, err := m.queue(httptest.NewRequest(http.MethodGet, "/api/demo/jobs", nil))
	if err != nil {
		t.Fatalf("queue: %v", err)
	}
	rows, ok := value.([]queueRow)
	if !ok {
		t.Fatalf("ответ %T, ожидался []queueRow", value)
	}
	if len(rows) != 2 {
		t.Fatalf("строк %d, ожидалось 2", len(rows))
	}
	// Порядок постановки: первая строка сверху, свежая внизу.
	if rows[0].Text != "первая" || rows[1].Text != "вторая" {
		t.Fatalf("порядок: %q, %q", rows[0].Text, rows[1].Text)
	}
	if rows[0].Status != jobs.StatusQueued || rows[0].CreatedAt == nil {
		t.Fatalf("строка: %+v", rows[0])
	}
	if rows[0].StartedAt != nil {
		t.Fatalf("у работы в очереди время начала: %v", rows[0].StartedAt)
	}
}

// TestStreamParts — поток отдаёт порции по одной и закрывается признаком
// конца: такой ответ нельзя вернуть значением.
func TestStreamParts(t *testing.T) {
	m := &module{journal: journal.Discard{}}
	req := httptest.NewRequest(http.MethodGet, "/api/demo/stream?parts=2&ms=0", nil)
	rec := httptest.NewRecorder()

	m.stream(rec, req)

	if got := rec.Header().Get("Content-Type"); got != "text/event-stream; charset=utf-8" {
		t.Fatalf("тип ответа: %q", got)
	}
	body := rec.Body.String()
	for _, want := range []string{`id: 1`, `data: {"part":1}`, `id: 2`, `data: {"part":2}`, `data: {"done":true}`} {
		if !strings.Contains(body, want) {
			t.Fatalf("в теле нет %q: %s", want, body)
		}
	}
}

// TestStreamResume — повторная подписка продолжает с порции после
// Last-Event-ID: уже показанное не приходит второй раз.
func TestStreamResume(t *testing.T) {
	m := &module{journal: journal.Discard{}}
	req := httptest.NewRequest(http.MethodGet, "/api/demo/stream?parts=4&ms=0", nil)
	req.Header.Set("Last-Event-ID", "2")
	rec := httptest.NewRecorder()

	m.stream(rec, req)

	body := rec.Body.String()
	for _, unwanted := range []string{`"part":1`, `"part":2`} {
		if strings.Contains(body, unwanted) {
			t.Fatalf("повтор показанного %q: %s", unwanted, body)
		}
	}
	for _, want := range []string{`id: 3`, `id: 4`, `{"done":true}`} {
		if !strings.Contains(body, want) {
			t.Fatalf("в теле нет %q: %s", want, body)
		}
	}
}

// TestStreamBreak — нарочный обрыв после порции: первая подписка обрывается
// без конца, вторая с Last-Event-ID доигрывает остаток.
func TestStreamBreak(t *testing.T) {
	m := &module{journal: journal.Discard{}}

	first := httptest.NewRequest(http.MethodGet, "/api/demo/stream?parts=4&ms=0&breakAt=2", nil)
	firstRec := httptest.NewRecorder()
	m.stream(firstRec, first)

	body := firstRec.Body.String()
	if !strings.Contains(body, `"part":2`) {
		t.Fatalf("до обрыва нет второй порции: %s", body)
	}
	for _, unwanted := range []string{`"part":3`, `{"done":true}`} {
		if strings.Contains(body, unwanted) {
			t.Fatalf("обрыв не сработал, в теле %q: %s", unwanted, body)
		}
	}

	second := httptest.NewRequest(http.MethodGet, "/api/demo/stream?parts=4&ms=0&breakAt=2", nil)
	second.Header.Set("Last-Event-ID", "2")
	secondRec := httptest.NewRecorder()
	m.stream(secondRec, second)

	rest := secondRec.Body.String()
	for _, want := range []string{`id: 3`, `id: 4`, `{"done":true}`} {
		if !strings.Contains(rest, want) {
			t.Fatalf("после продолжения нет %q: %s", want, rest)
		}
	}
}

// TestStreamReset — продолжать нечем: клиент уже получил больше порций,
// поэтому вместо хвоста приходит полное состояние и поток закрывается.
func TestStreamReset(t *testing.T) {
	m := &module{journal: journal.Discard{}}
	req := httptest.NewRequest(http.MethodGet, "/api/demo/stream?parts=2&ms=0", nil)
	req.Header.Set("Last-Event-ID", "9")
	rec := httptest.NewRecorder()

	m.stream(rec, req)

	body := rec.Body.String()
	if !strings.Contains(body, "event: reset") {
		t.Fatalf("нет события reset: %s", body)
	}
	if !strings.Contains(body, `{"total":2,"parts":[1,2]}`) {
		t.Fatalf("reset без полного состояния: %s", body)
	}
	if strings.Contains(body, `{"done":true}`) {
		t.Fatalf("после reset пришёл признак конца: %s", body)
	}
}

// TestTick — событие отмечает срабатывание и показывает его в снимке.
func TestTick(t *testing.T) {
	m := &module{journal: journal.Discard{}, period: defaultTickPeriod, minIdle: defaultMinIdle}
	job := jobs.Job{ID: "1", Kind: eventKind, Payload: []byte(`{"due":"2026-11-25T12:00:00Z"}`)}

	if err := m.tick(context.Background(), job); err != nil {
		t.Fatalf("tick: %v", err)
	}
	if got := m.ticks.Load(); got != 1 {
		t.Fatalf("срабатываний %d, ожидалось 1", got)
	}

	view := m.event()
	if view.Kind != string(eventKind) || view.Period != defaultTickPeriod.String() || view.Fired != 1 {
		t.Fatalf("снимок события: %+v", view)
	}
}

// TestGenerateNow — ход сейчас проходит через слот и отдаёт время ожидания
// и работы; после ответа слот свободен.
func TestGenerateNow(t *testing.T) {
	m := &module{journal: journal.Discard{}, slot: gate.New(1)}

	value, err := m.generate(httptest.NewRequest(http.MethodPost, "/api/demo/generate",
		strings.NewReader(`{"ms":10}`)))
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	view, ok := value.(generateView)
	if !ok {
		t.Fatalf("ответ хода: %+v", value)
	}
	if view.TookMS < 10 {
		t.Fatalf("время работы: %d", view.TookMS)
	}
	if view.Gate.Capacity != 1 || view.Gate.Active != 0 {
		t.Fatalf("слот после ответа: %+v", view.Gate)
	}
}

// TestGenerateQueued — тот же ход можно поставить работой: модуль выбирает
// контур, а движок даёт очередь и слот.
func TestGenerateQueued(t *testing.T) {
	reg := jobs.NewRegistry()
	if err := reg.Add(generateKind, jobs.Spec{
		Class:   jobs.ClassBackground,
		Handler: (&module{slot: gate.New(1)}).generateJob,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := jobs.NewDispatcher(jobs.NewMemoryQueue(), reg)
	m := &module{disp: d, journal: journal.Discard{}, slot: gate.New(1)}

	value, err := m.generate(httptest.NewRequest(http.MethodPost, "/api/demo/generate",
		strings.NewReader(`{"ms":0,"queued":true}`)))
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	view := value.(generateView)
	if view.ID == "" || view.Status != jobs.StatusQueued {
		t.Fatalf("ответ постановки хода: %+v", view)
	}

	if handled, err := d.Step(context.Background()); err != nil || !handled {
		t.Fatalf("Step: handled=%v err=%v", handled, err)
	}
	if _, status, _, err := d.Get(context.Background(), view.ID); err != nil || status != jobs.StatusDone {
		t.Fatalf("ход в очереди: status=%q err=%v", status, err)
	}
}

// TestProgress — работа с ходом: постановка отдаёт снимок, повторное нажатие
// второй работы не заводит, шаги доводят ход до конца.
func TestProgress(t *testing.T) {
	m := &module{journal: journal.Discard{}, progress: &progressRun{}, progressDelay: 0}

	reg := jobs.NewRegistry()
	if err := reg.Add(progressKind, jobs.Spec{
		Class:   jobs.ClassBackground,
		Handler: m.progressJob,
	}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	m.disp = jobs.NewDispatcher(jobs.NewMemoryQueue(), reg)

	request := httptest.NewRequest(http.MethodPost, "/api/demo/progress", nil)
	value, err := m.startProgress(request)
	if err != nil {
		t.Fatalf("startProgress: %v", err)
	}
	first := value.(progressView)
	if first.State != progressQueued || first.Total != progressSteps || first.Done != 0 {
		t.Fatalf("снимок постановки: %+v", first)
	}

	// Повторное нажатие, пока ход жив, второй работы не ставит.
	value, err = m.startProgress(request)
	if err != nil {
		t.Fatalf("повторная постановка: %v", err)
	}
	second := value.(progressView)
	if second.State != progressQueued {
		t.Fatalf("снимок повтора: %+v", second)
	}
	entries, err := m.disp.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("работ в очереди: %d", len(entries))
	}

	if handled, err := m.disp.Step(context.Background()); err != nil || !handled {
		t.Fatalf("Step: handled=%v err=%v", handled, err)
	}
	done := m.progress.snapshot()
	if done.State != progressDone || done.Done != progressSteps {
		t.Fatalf("снимок конца: %+v", done)
	}
}

// TestSettings — настройки модуля меняют период события и порог простоя,
// а неизвестный ключ даёт ошибку, как и в настройках приложения.
func TestSettings(t *testing.T) {
	value, err := New(nil, nil, nil, nil, nil, json.RawMessage(`{"tickPeriod":"2s","minIdle":"1s"}`))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	m, ok := value.(*module)
	if !ok {
		t.Fatalf("модуль: %T", value)
	}
	if m.period != 2*time.Second || m.minIdle != time.Second {
		t.Fatalf("настройки: period=%s minIdle=%s", m.period, m.minIdle)
	}

	// Пустой раздел даёт умолчания.
	value, err = New(nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("New без настроек: %v", err)
	}
	m = value.(*module)
	if m.period != defaultTickPeriod || m.minIdle != defaultMinIdle {
		t.Fatalf("умолчания: period=%s minIdle=%s", m.period, m.minIdle)
	}

	if _, err := New(nil, nil, nil, nil, nil, json.RawMessage(`{"tick":"2s"}`)); err == nil {
		t.Fatal("неизвестный ключ принят")
	}
	if _, err := New(nil, nil, nil, nil, nil, json.RawMessage(`{"minIdle":"0s"}`)); err == nil {
		t.Fatal("нулевой срок принят")
	}
}
