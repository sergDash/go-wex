package demo

import "sync"

// Состояния хода демонстрационной работы. Совпадают со статусами очереди
// там, где смысл тот же, чтобы экран переводил их одним словарём; idle —
// «работа ещё не ставилась».
const (
	progressIdle    = "idle"
	progressQueued  = "queued"
	progressRunning = "running"
	progressDone    = "done"
	progressFailed  = "failed"
)

// progressView — снимок хода работы для экрана: сколько шагов сделано,
// сколько всего и в каком состоянии работа. Поля названы так же, как поля
// состояния страницы, поэтому клиенту не нужно перекладывать данные.
type progressView struct {
	Total int    `json:"total"`
	Done  int    `json:"done"`
	State string `json:"state"`
}

// progressRun — ход одной демонстрационной работы. Живёт в памяти модуля:
// очередь хранит намерение выполнить работу, а не то, на каком шаге оно
// сейчас. После перезапуска ход начинается заново — так же, как в TNS
// начинается заново прогресс докачки.
type progressRun struct {
	mu    sync.Mutex
	total int
	done  int
	state string
}

// reset заводит новый ход: работа поставлена и ждёт разборщика.
func (p *progressRun) reset(total int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.total = total
	p.done = 0
	p.state = progressQueued
}

// run отмечает начало выполнения: экран должен отличать «ждёт» от «идёт».
func (p *progressRun) run() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.state = progressRunning
}

// step записывает сделанный шаг.
func (p *progressRun) step() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.done++
}

// finish отмечает конец: все шаги сделаны.
func (p *progressRun) finish() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.done = p.total
	p.state = progressDone
}

// fail отмечает отказ: поток должен закрыться, а не ждать конца, которого
// не будет.
func (p *progressRun) fail() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.state = progressFailed
}

// snapshot отдаёт снимок для ответа и потока обновлений. Ноль шагов
// означает, что работа ещё не ставилась.
func (p *progressRun) snapshot() progressView {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.total == 0 {
		return progressView{State: progressIdle}
	}
	return progressView{Total: p.total, Done: p.done, State: p.state}
}
