package codec

import (
	"errors"
	"fmt"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
)

var (
	ErrBufferTooShort    = errors.New("sbe payload shorter than header")
	ErrUnexpectedSchema  = errors.New("unexpected sbe schema id")
	ErrUnknownTemplateID = errors.New("unknown sbe template id")
)

// Header holds decoded fields from the 8-byte SBE message header.
type Header struct {
	BlockLength uint16
	TemplateID  uint16
	SchemaID    uint16
	Version     uint16
}

// DecodeHeader reads and validates the SBE MessageHeader without allocating.
func DecodeHeader(buf []byte) (Header, error) {
	if uint64(len(buf)) < sbe.MessageHeaderEncodedLength {
		return Header{}, ErrBufferTooShort
	}
	var hdr sbe.MessageHeader
	hdr.Wrap(buf, 0, uint64(sbe.MessageHeaderSbeSchemaVersion), uint64(len(buf)))

	h := Header{
		BlockLength: hdr.BlockLength(),
		TemplateID:  hdr.TemplateId(),
		SchemaID:    hdr.SchemaId(),
		Version:     hdr.Version(),
	}
	if h.SchemaID != sbe.MessageHeaderSbeSchemaID {
		return Header{}, fmt.Errorf("%w: got %d, want %d", ErrUnexpectedSchema, h.SchemaID, sbe.MessageHeaderSbeSchemaID)
	}
	return h, nil
}

// Decoder owns reusable SBE flyweight instances for zero-allocation decoding per goroutine.
type Decoder struct {
	AddOrder     sbe.AddOrder
	ModifyOrder  sbe.ModifyOrder
	CancelOrder  sbe.CancelOrder
	ExecuteOrder sbe.ExecuteOrder
	TopOfBookL1  sbe.TopOfBookL1
	BookUpdateL2 sbe.BookUpdateL2
	TriggerEvent sbe.TriggerEvent
}

// Wrap inspects the 8-byte SBE header and wraps the matching flyweight over buf.
func (d *Decoder) Wrap(buf []byte) (uint16, error) {
	h, err := DecodeHeader(buf)
	if err != nil {
		return 0, err
	}
	bufLen := uint64(len(buf))
	offset := sbe.MessageHeaderEncodedLength
	blockLen := uint64(h.BlockLength)
	ver := uint64(h.Version)
	if offset+blockLen > bufLen {
		return 0, ErrBufferTooShort
	}

	switch h.TemplateID {
	case sbe.AddOrderSbeTemplateID:
		d.AddOrder.WrapForDecode(buf, offset, blockLen, ver, bufLen)
	case sbe.ModifyOrderSbeTemplateID:
		d.ModifyOrder.WrapForDecode(buf, offset, blockLen, ver, bufLen)
	case sbe.CancelOrderSbeTemplateID:
		d.CancelOrder.WrapForDecode(buf, offset, blockLen, ver, bufLen)
	case sbe.ExecuteOrderSbeTemplateID:
		d.ExecuteOrder.WrapForDecode(buf, offset, blockLen, ver, bufLen)
	case sbe.TopOfBookL1SbeTemplateID:
		d.TopOfBookL1.WrapForDecode(buf, offset, blockLen, ver, bufLen)
	case sbe.BookUpdateL2SbeTemplateID:
		d.BookUpdateL2.WrapForDecode(buf, offset, blockLen, ver, bufLen)
	case sbe.TriggerEventSbeTemplateID:
		d.TriggerEvent.WrapForDecode(buf, offset, blockLen, ver, bufLen)
	default:
		return 0, fmt.Errorf("%w: %d", ErrUnknownTemplateID, h.TemplateID)
	}
	return h.TemplateID, nil
}
