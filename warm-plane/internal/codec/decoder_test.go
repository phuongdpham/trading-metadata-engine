package codec

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/phuongdpham/trading-marketdata-engine/warm-plane/pkg/sbe"
)

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

func TestJavaToGoGoldenFixtures(t *testing.T) {
	var dec Decoder

	t.Run("AddOrder", func(t *testing.T) {
		buf := loadFixture(t, "add_order.bin")
		tid, err := dec.Wrap(buf)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if tid != sbe.AddOrderSbeTemplateID {
			t.Fatalf("templateId = %d, want %d", tid, sbe.AddOrderSbeTemplateID)
		}
		m := &dec.AddOrder
		if m.SeqNum() != 100001 || m.IngestTsNs() != 1700000000123456789 ||
			m.ExchangeTsNs() != 1700000000123400000 || m.OrderId() != 9000000001 ||
			m.PriceTicks() != 1000500 || m.Qty() != 250 ||
			m.SymbolId() != 42 || m.Side() != sbe.Side_BID {
			t.Fatalf("AddOrder mismatch: seq=%d ingest=%d exch=%d oid=%d px=%d qty=%d sym=%d side=%v",
				m.SeqNum(), m.IngestTsNs(), m.ExchangeTsNs(), m.OrderId(),
				m.PriceTicks(), m.Qty(), m.SymbolId(), m.Side())
		}
	})

	t.Run("ModifyOrder", func(t *testing.T) {
		buf := loadFixture(t, "modify_order.bin")
		tid, err := dec.Wrap(buf)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if tid != sbe.ModifyOrderSbeTemplateID {
			t.Fatalf("templateId = %d, want %d", tid, sbe.ModifyOrderSbeTemplateID)
		}
		m := &dec.ModifyOrder
		if m.SeqNum() != 100002 || m.IngestTsNs() != 1700000000223456789 ||
			m.ExchangeTsNs() != 1700000000223400000 || m.OrderId() != 9000000001 ||
			m.NewPriceTicks() != 1001000 || m.NewQty() != 300 || m.SymbolId() != 42 {
			t.Fatalf("ModifyOrder mismatch")
		}
	})

	t.Run("CancelOrder", func(t *testing.T) {
		buf := loadFixture(t, "cancel_order.bin")
		tid, err := dec.Wrap(buf)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if tid != sbe.CancelOrderSbeTemplateID {
			t.Fatalf("templateId = %d, want %d", tid, sbe.CancelOrderSbeTemplateID)
		}
		m := &dec.CancelOrder
		if m.SeqNum() != 100003 || m.IngestTsNs() != 1700000000323456789 ||
			m.ExchangeTsNs() != 1700000000323400000 || m.OrderId() != 9000000001 ||
			m.CancelQty() != 50 || m.SymbolId() != 42 {
			t.Fatalf("CancelOrder mismatch")
		}
	})

	t.Run("ExecuteOrder", func(t *testing.T) {
		buf := loadFixture(t, "execute_order.bin")
		tid, err := dec.Wrap(buf)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if tid != sbe.ExecuteOrderSbeTemplateID {
			t.Fatalf("templateId = %d, want %d", tid, sbe.ExecuteOrderSbeTemplateID)
		}
		m := &dec.ExecuteOrder
		if m.SeqNum() != 100004 || m.IngestTsNs() != 1700000000423456789 ||
			m.ExchangeTsNs() != 1700000000423400000 || m.OrderId() != 9000000001 ||
			m.ExecPriceTicks() != 1001000 || m.ExecQty() != 100 ||
			m.MatchId() != 7770001 || m.SymbolId() != 42 {
			t.Fatalf("ExecuteOrder mismatch")
		}
	})

	t.Run("TopOfBookL1", func(t *testing.T) {
		buf := loadFixture(t, "top_of_book_l1.bin")
		tid, err := dec.Wrap(buf)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if tid != sbe.TopOfBookL1SbeTemplateID {
			t.Fatalf("templateId = %d, want %d", tid, sbe.TopOfBookL1SbeTemplateID)
		}
		m := &dec.TopOfBookL1
		if m.BookSeqNum() != 500001 || m.AeronPosition() != 1048576 ||
			m.IngestTsNs() != 1700000000500000000 || m.PublishTsNs() != 1700000000500001500 ||
			m.BestBidTicks() != 999900 || m.BestBidQty() != 1200 ||
			m.BestAskTicks() != 1000100 || m.BestAskQty() != 800 ||
			m.LastTradeTicks() != 1000000 || m.LastTradeQty() != 100 ||
			m.RollingVol5m() != 250000 || m.SymbolId() != 7 {
			t.Fatalf("TopOfBookL1 mismatch")
		}
	})

	t.Run("BookUpdateL2", func(t *testing.T) {
		buf := loadFixture(t, "book_update_l2.bin")
		tid, err := dec.Wrap(buf)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if tid != sbe.BookUpdateL2SbeTemplateID {
			t.Fatalf("templateId = %d, want %d", tid, sbe.BookUpdateL2SbeTemplateID)
		}
		m := &dec.BookUpdateL2
		if m.BookSeqNum() != 500002 || m.AeronPosition() != 1048832 ||
			m.IngestTsNs() != 1700000000600000000 || m.PublishTsNs() != 1700000000600002000 ||
			m.LastTradeTicks() != 940000 || m.RollingVol5m() != 310000 ||
			m.SymbolId() != 7 || m.Flags() != 3 {
			t.Fatalf("BookUpdateL2 root mismatch")
		}

		bids := m.Bids()
		if bids.Count() != 2 {
			t.Fatalf("bids count = %d, want 2", bids.Count())
		}
		bids.Next()
		if bids.PriceTicks() != 939900 || bids.Qty() != 500 || bids.OrderCount() != 4 {
			t.Fatalf("bid[0] mismatch: px=%d qty=%d cnt=%d", bids.PriceTicks(), bids.Qty(), bids.OrderCount())
		}
		bids.Next()
		if bids.PriceTicks() != 939800 || bids.Qty() != 900 || bids.OrderCount() != 6 {
			t.Fatalf("bid[1] mismatch: px=%d qty=%d cnt=%d", bids.PriceTicks(), bids.Qty(), bids.OrderCount())
		}

		asks := m.Asks()
		if asks.Count() != 2 {
			t.Fatalf("asks count = %d, want 2", asks.Count())
		}
		asks.Next()
		if asks.PriceTicks() != 940100 || asks.Qty() != 400 || asks.OrderCount() != 2 {
			t.Fatalf("ask[0] mismatch: px=%d qty=%d cnt=%d", asks.PriceTicks(), asks.Qty(), asks.OrderCount())
		}
		asks.Next()
		if asks.PriceTicks() != 940200 || asks.Qty() != 750 || asks.OrderCount() != 5 {
			t.Fatalf("ask[1] mismatch: px=%d qty=%d cnt=%d", asks.PriceTicks(), asks.Qty(), asks.OrderCount())
		}
	})

	t.Run("TriggerEvent", func(t *testing.T) {
		buf := loadFixture(t, "trigger_event.bin")
		tid, err := dec.Wrap(buf)
		if err != nil {
			t.Fatalf("wrap: %v", err)
		}
		if tid != sbe.TriggerEventSbeTemplateID {
			t.Fatalf("templateId = %d, want %d", tid, sbe.TriggerEventSbeTemplateID)
		}
		m := &dec.TriggerEvent
		if m.TriggerSeq() != 88001 || m.OrderId() != 555000999 || m.OcoGroupId() != 44001 ||
			m.TriggerPriceTicks() != 980000 || m.LimitPriceTicks() != 975000 ||
			m.Qty() != 150 || m.TriggeredTsNs() != 1700000000700000000 ||
			m.SourceBookSeq() != 500002 || m.SymbolId() != 7 ||
			m.Side() != sbe.Side_ASK || m.OrderType() != sbe.OrdType_STOP_LIMIT {
			t.Fatalf("TriggerEvent mismatch")
		}
	})
}

func TestTopOfBookDecodeZeroAllocs(t *testing.T) {
	buf := loadFixture(t, "top_of_book_l1.bin")
	var dec Decoder
	var sink int64
	allocs := testing.AllocsPerRun(1000, func() {
		tid, err := dec.Wrap(buf)
		if err != nil || tid != sbe.TopOfBookL1SbeTemplateID {
			t.Fatalf("unexpected wrap result: tid=%d err=%v", tid, err)
		}
		sink += dec.TopOfBookL1.BestBidTicks() + dec.TopOfBookL1.RollingVol5m()
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op decoding TopOfBookL1, got %.2f", allocs)
	}
	if sink == 0 {
		t.Fatal("unexpected zero sink")
	}
}

func TestDecodeHeaderErrors(t *testing.T) {
	if _, err := DecodeHeader([]byte{1, 2, 3}); err != ErrBufferTooShort {
		t.Fatalf("got %v, want ErrBufferTooShort", err)
	}
	badSchema := make([]byte, 8)
	badSchema[4] = 99
	if _, err := DecodeHeader(badSchema); err == nil {
		t.Fatal("expected error for wrong schema id")
	}
}
