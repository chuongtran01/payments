package notification

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/smtp"
	"net/textproto"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type Sender interface {
	Send(ctx context.Context, m Message) error
}

type SMTP struct {
	Addr string // host:port
	From string // an address, like no-reply@payment.example.com
}

func (s *SMTP) Send(ctx context.Context, m Message) error {
	ctx, span := tracer.Start(
		ctx,
		"smtp send",
		trace.WithSpanKind(trace.SpanKindClient),
	)
	defer span.End()

	err := s.send(ctx, m)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}

	var reply *textproto.Error
	if errors.As(err, &reply) && reply.Code >= 500 {
		return Permanent(err)
	}
	return err
}

func (s SMTP) send(ctx context.Context, m Message) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", s.Addr)
	if err != nil {
		return fmt.Errorf("smtp: %w", err)
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		conn.SetDeadline(deadline) // net/smtp knows nothing about contexts
	}
	host, _, _ := net.SplitHostPort(s.Addr)
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		return fmt.Errorf("smtp: %w", err)
	}
	if err := c.Mail(s.From); err != nil {
		return err
	}
	if err := c.Rcpt(m.To); err != nil {
		return err
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(format(s.From, m)); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return c.Quit()
}

func format(from string, m Message) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "From: Payments <%s>\r\nTo: %s\r\nSubject: %s\r\n", from, m.To, m.Subject)
	fmt.Fprintf(&b, "Message-ID: <%s@payments.example>\r\n", m.EventID)
	fmt.Fprintf(&b, "Date: %s\r\n", time.Now().Format(time.RFC1123Z))
	fmt.Fprintf(&b, "Content-Type: text/plain; charset=utf-8\r\n\r\n%s\r\n", m.Body)
	return b.Bytes()
}
