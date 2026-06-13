package otlpnatsjetstreamreceiver

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/m3nowak/otelcol-nats/internal/natsjetstream"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
)

func TestConsumeMessageTerminatesForMalformedProtobuf(t *testing.T) {
	rcv := newTestReceiver(t)
	rcv.registerTracesConsumer(testTracesConsumer(t, nil))

	action, err := rcv.consumeMessage(testMessage(natsjetstream.Subject("otlp", natsjetstream.SignalTraces), []byte("not protobuf")))
	if err == nil {
		t.Fatal("expected error for malformed protobuf")
	}
	if action != ackActionTerm {
		t.Fatalf("expected Term action, got %v", action)
	}
}

func TestConsumeMessageTerminatesUnsupportedSubject(t *testing.T) {
	rcv := newTestReceiver(t)

	action, err := rcv.consumeMessage(testMessage("otlp.unknown", []byte("payload")))
	if err == nil {
		t.Fatal("expected error for unsupported subject")
	}
	if action != ackActionTerm {
		t.Fatalf("expected Term action, got %v", action)
	}
}

func TestConsumeMessageAcksOnTracesSuccess(t *testing.T) {
	rcv := newTestReceiver(t)
	rcv.registerTracesConsumer(testTracesConsumer(t, nil))

	payload := marshalTraces(t, testTraces())
	action, err := rcv.consumeMessage(testMessage(natsjetstream.Subject("otlp", natsjetstream.SignalTraces), payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if action != ackActionAck {
		t.Fatalf("expected Ack action, got %v", action)
	}
}

func TestConsumeMessageNaksOnTracesError(t *testing.T) {
	rcv := newTestReceiver(t)
	downstreamErr := errors.New("downstream failed")
	rcv.registerTracesConsumer(testTracesConsumer(t, downstreamErr))

	payload := marshalTraces(t, testTraces())
	action, err := rcv.consumeMessage(testMessage(natsjetstream.Subject("otlp", natsjetstream.SignalTraces), payload))
	if !errors.Is(err, downstreamErr) {
		t.Fatalf("expected downstream error, got %v", err)
	}
	if action != ackActionNak {
		t.Fatalf("expected Nak action, got %v", action)
	}
}

func TestConsumeMessageAcksWhenTracesConsumerNotRegistered(t *testing.T) {
	rcv := newTestReceiver(t)

	payload := marshalTraces(t, testTraces())
	action, err := rcv.consumeMessage(testMessage(natsjetstream.Subject("otlp", natsjetstream.SignalTraces), payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if action != ackActionAck {
		t.Fatalf("expected Ack action, got %v", action)
	}
}

func TestConsumeMessageAcksOnMetricsSuccess(t *testing.T) {
	rcv := newTestReceiver(t)
	rcv.registerMetricsConsumer(testMetricsConsumer(t, nil))

	payload := marshalMetrics(t, testMetrics())
	action, err := rcv.consumeMessage(testMessage(natsjetstream.Subject("otlp", natsjetstream.SignalMetrics), payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if action != ackActionAck {
		t.Fatalf("expected Ack action, got %v", action)
	}
}

func TestConsumeMessageAcksOnLogsSuccess(t *testing.T) {
	rcv := newTestReceiver(t)
	rcv.registerLogsConsumer(testLogsConsumer(t, nil))

	payload := marshalLogs(t, testLogs())
	action, err := rcv.consumeMessage(testMessage(natsjetstream.Subject("otlp", natsjetstream.SignalLogs), payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if action != ackActionAck {
		t.Fatalf("expected Ack action, got %v", action)
	}
}

func newTestReceiver(t *testing.T) *receiverComponent {
	t.Helper()

	set := receiver.Settings{
		ID:                component.MustNewID("otlp_nats_jetstream"),
		TelemetrySettings: componenttest.NewNopTelemetrySettings(),
	}

	obsreport, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             set.ID,
		Transport:              "nats_jetstream",
		ReceiverCreateSettings: set,
	})
	if err != nil {
		t.Fatalf("create obsreport: %v", err)
	}

	return &receiverComponent{
		cfg:       createDefaultConfig().(*Config),
		set:       set,
		obsreport: obsreport,
	}
}

func testMessage(subject string, data []byte) *testJetStreamMsg {
	return &testJetStreamMsg{
		subject: subject,
		data:    data,
	}
}

type testJetStreamMsg struct {
	subject string
	data    []byte
}

func (m *testJetStreamMsg) Headers() nats.Header { return nil }
func (m *testJetStreamMsg) Data() []byte         { return m.data }
func (m *testJetStreamMsg) Subject() string      { return m.subject }
func (m *testJetStreamMsg) Reply() string        { return "" }
func (m *testJetStreamMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return nil, errors.New("not implemented")
}
func (m *testJetStreamMsg) Ack() error                       { return nil }
func (m *testJetStreamMsg) Nak() error                       { return nil }
func (m *testJetStreamMsg) NakWithDelay(time.Duration) error { return nil }
func (m *testJetStreamMsg) Term() error                      { return nil }
func (m *testJetStreamMsg) TermWithReason(string) error      { return nil }
func (m *testJetStreamMsg) InProgress() error                { return nil }
func (m *testJetStreamMsg) DoubleAck(context.Context) error  { return nil }

func testTraces() ptrace.Traces {
	traces := ptrace.NewTraces()
	resourceSpans := traces.ResourceSpans().AppendEmpty()
	scopeSpans := resourceSpans.ScopeSpans().AppendEmpty()
	scopeSpans.Spans().AppendEmpty().SetName("test-span")
	return traces
}

func testMetrics() pmetric.Metrics {
	metrics := pmetric.NewMetrics()
	resourceMetrics := metrics.ResourceMetrics().AppendEmpty()
	scopeMetrics := resourceMetrics.ScopeMetrics().AppendEmpty()
	metric := scopeMetrics.Metrics().AppendEmpty()
	metric.SetName("test-metric")
	metric.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
	return metrics
}

func testLogs() plog.Logs {
	logs := plog.NewLogs()
	resourceLogs := logs.ResourceLogs().AppendEmpty()
	scopeLogs := resourceLogs.ScopeLogs().AppendEmpty()
	scopeLogs.LogRecords().AppendEmpty().Body().SetStr("test-log")
	return logs
}

func marshalTraces(t *testing.T, traces ptrace.Traces) []byte {
	t.Helper()
	request := ptraceotlp.NewExportRequestFromTraces(traces)
	data, err := request.MarshalProto()
	if err != nil {
		t.Fatalf("marshal traces: %v", err)
	}
	return data
}

func marshalMetrics(t *testing.T, metrics pmetric.Metrics) []byte {
	t.Helper()
	request := pmetricotlp.NewExportRequestFromMetrics(metrics)
	data, err := request.MarshalProto()
	if err != nil {
		t.Fatalf("marshal metrics: %v", err)
	}
	return data
}

func marshalLogs(t *testing.T, logs plog.Logs) []byte {
	t.Helper()
	request := plogotlp.NewExportRequestFromLogs(logs)
	data, err := request.MarshalProto()
	if err != nil {
		t.Fatalf("marshal logs: %v", err)
	}
	return data
}

func testTracesConsumer(t *testing.T, err error) consumer.Traces {
	t.Helper()
	c, cerr := consumer.NewTraces(func(context.Context, ptrace.Traces) error { return err })
	if cerr != nil {
		t.Fatalf("create traces consumer: %v", cerr)
	}
	return c
}

func testMetricsConsumer(t *testing.T, err error) consumer.Metrics {
	t.Helper()
	c, cerr := consumer.NewMetrics(func(context.Context, pmetric.Metrics) error { return err })
	if cerr != nil {
		t.Fatalf("create metrics consumer: %v", cerr)
	}
	return c
}

func testLogsConsumer(t *testing.T, err error) consumer.Logs {
	t.Helper()
	c, cerr := consumer.NewLogs(func(context.Context, plog.Logs) error { return err })
	if cerr != nil {
		t.Fatalf("create logs consumer: %v", cerr)
	}
	return c
}
