package health

import (
	"encoding/json"
	"testing"
	"time"
)

func TestReportLifecycle(t *testing.T) {
	now := time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)
	s := New(true)

	serving, r := s.Report(now)
	if serving || r.Status != StatusLoading || r.Kafka != "up" || s.Ready() {
		t.Errorf("до загрузки: serving %v %+v", serving, r)
	}
	if r.Snapshot.Version != 0 || r.Snapshot.AgeSeconds != nil || r.Consumer.Lag != nil {
		t.Errorf("до загрузки снапшота и отставания нет: %+v", r)
	}
	body, _ := json.Marshal(r)
	if string(body) != `{"status":"loading","snapshot":{"version":0,"age_seconds":null},"consumer":{"lag":null},"kafka":"up"}` {
		t.Errorf("тело ответа: %s", body)
	}

	s.SetPartitions(3)
	s.SetLag(0, 2)
	s.SetLag(1, 0)
	if _, r = s.Report(now); r.Consumer.Lag != nil {
		t.Error("отставание известно только после данных по всем партициям")
	}
	s.SetLag(2, 5)
	s.SetReady()
	s.SetSnapshot(7, now.Add(-3200*time.Millisecond))
	serving, r = s.Report(now)
	if !serving || r.Status != StatusOK || !s.Ready() {
		t.Errorf("готов: serving %v %+v", serving, r)
	}
	if r.Snapshot.Version != 7 || r.Snapshot.AgeSeconds == nil || *r.Snapshot.AgeSeconds != 3.2 || r.Consumer.Lag == nil || *r.Consumer.Lag != 7 {
		t.Errorf("снапшот и отставание: %+v", r)
	}

	s.SetKafka(false)
	serving, r = s.Report(now)
	if !serving || r.Status != StatusDegraded || r.Kafka != "down" || !s.Ready() {
		t.Errorf("брокер недоступен: serving %v %+v", serving, r)
	}
	s.SetKafka(true)
	if _, r = s.Report(now); r.Status != StatusOK {
		t.Errorf("брокер вернулся: %+v", r)
	}
	s.SetCore(false)
	if serving, r = s.Report(now); !serving || r.Status != StatusDegraded || r.Kafka != "up" {
		t.Errorf("ядро недоступно: serving %v %+v", serving, r)
	}
	s.SetCore(true)
	s.SetLoading()
	if serving, r = s.Report(now); serving || r.Status != StatusLoading || s.Ready() {
		t.Errorf("ядро перезапустилось без состояния: serving %v %+v", serving, r)
	}
	s.SetReady()

	// Часы могли уйти назад: возраст не бывает отрицательным.
	if _, r = s.Report(now.Add(-time.Hour)); *r.Snapshot.AgeSeconds != 0 {
		t.Errorf("возраст %v", *r.Snapshot.AgeSeconds)
	}
}

func TestReportDownAndLoadingWithoutKafka(t *testing.T) {
	s := New(false)
	serving, r := s.Report(time.Now())
	if serving || r.Status != StatusLoading || r.Kafka != "down" {
		t.Errorf("загрузка без брокера: serving %v %+v", serving, r)
	}
	s.SetDown()
	serving, r = s.Report(time.Now())
	if serving || r.Status != StatusDown || s.Ready() {
		t.Errorf("датасет загрузить не из чего: serving %v %+v", serving, r)
	}
}
