package model

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	pb "tributary/internal/gen/tributaryv1"
)

// Marshal encodes an event as the FeedbackEvent v1 Protobuf message (the queue contract).
func Marshal(e *FeedbackEvent) ([]byte, error) {
	m := &pb.FeedbackEvent{
		TenantId:     e.TenantID,
		Source:       string(e.Source),
		ExternalId:   e.ExternalID,
		DeliveryId:   e.DeliveryID,
		VersionTs:    e.Version.TS,
		VersionTb:    e.Version.TB,
		Deleted:      e.Deleted,
		Text:         e.Text,
		Author:       e.Author,
		CreatedAtUs:  e.CreatedAt.UnixMicro(),
		ReceivedAtUs: e.ReceivedAt.UnixMicro(),
	}
	if len(e.Attrs) > 0 {
		m.Attrs = make(map[string]*pb.AttrValue, len(e.Attrs))
		for k, v := range e.Attrs {
			switch v.Kind {
			case AttrString:
				m.Attrs[k] = &pb.AttrValue{Value: &pb.AttrValue_S{S: v.S}}
			case AttrNumber:
				m.Attrs[k] = &pb.AttrValue{Value: &pb.AttrValue_N{N: v.N}}
			case AttrBool:
				m.Attrs[k] = &pb.AttrValue{Value: &pb.AttrValue_B{B: v.B}}
			}
		}
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(m)
}

// Unmarshal decodes a queue payload.
func Unmarshal(b []byte) (*FeedbackEvent, error) {
	var m pb.FeedbackEvent
	if err := proto.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("decode FeedbackEvent: %w", err)
	}
	e := &FeedbackEvent{
		TenantID:   m.TenantId,
		Source:     Source(m.Source),
		ExternalID: m.ExternalId,
		DeliveryID: m.DeliveryId,
		Version:    Version{TS: m.VersionTs, TB: m.VersionTb},
		Deleted:    m.Deleted,
		Text:       m.Text,
		Author:     m.Author,
		CreatedAt:  time.UnixMicro(m.CreatedAtUs).UTC(),
		ReceivedAt: time.UnixMicro(m.ReceivedAtUs).UTC(),
	}
	if len(m.Attrs) > 0 {
		e.Attrs = make(map[string]AttrValue, len(m.Attrs))
		for k, v := range m.Attrs {
			switch x := v.Value.(type) {
			case *pb.AttrValue_S:
				e.Attrs[k] = StringAttr(x.S)
			case *pb.AttrValue_N:
				e.Attrs[k] = NumberAttr(x.N)
			case *pb.AttrValue_B:
				e.Attrs[k] = BoolAttr(x.B)
			}
		}
	}
	return e, nil
}
