// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire

// Message is a decoded message; Type is its type ID.
type Message interface {
	Type() uint8
}

func check(b []byte, typ uint8, n int) error {
	if len(b) >= MsgHeaderLen {
		if b[0] != typ {
			return ErrWrongType
		}
		// NextMessage cuts a message at its Message Length, so a short one also looks truncated.
		if int(b[1]) < n {
			return ErrMessageLength
		}
	}
	if len(b) < n {
		return ErrMessageTruncated
	}
	return nil
}

// Heartbeat (0x01, 16 bytes) is the mktdata liveness signal.
type Heartbeat struct {
	ChannelID uint8
	Timestamp uint64
}

func (Heartbeat) Type() uint8 { return TypeHeartbeat }

// DecodeHeartbeat decodes a Heartbeat message, header included.
func DecodeHeartbeat(b []byte) (Heartbeat, error) {
	if err := check(b, TypeHeartbeat, LenHeartbeat); err != nil {
		return Heartbeat{}, err
	}
	return Heartbeat{ChannelID: b[4], Timestamp: le.Uint64(b[8:])}, nil
}

// InstrumentDefinition (0x02, 130 bytes, schema 3) maps an Instrument ID to its reference data.
// Text fields are fixed NUL-padded arrays; read them with [Text].
type InstrumentDefinition struct {
	InstrumentID  uint32
	SourceID      uint16
	Symbol        [64]byte
	Leg1          [8]byte
	Leg2          [8]byte
	AssetClass    uint8
	PriceExponent int8
	QtyExponent   int8
	MarketModel   uint8
	TickSize      int64
	LotSize       uint64
	ContractValue uint64
	Expiry        uint64
	SettleType    uint8
	PriceBound    uint8
	ManifestSeq   uint16
}

func (InstrumentDefinition) Type() uint8 { return TypeInstrumentDefinition }

// DecodeInstrumentDefinition decodes a schema 3 InstrumentDefinition, header included.
func DecodeInstrumentDefinition(b []byte) (InstrumentDefinition, error) {
	if err := check(b, TypeInstrumentDefinition, LenInstrumentDefinition); err != nil {
		return InstrumentDefinition{}, err
	}
	m := InstrumentDefinition{
		InstrumentID:  le.Uint32(b[4:]),
		SourceID:      le.Uint16(b[8:]),
		AssetClass:    b[90],
		PriceExponent: int8(b[91]),
		QtyExponent:   int8(b[92]),
		MarketModel:   b[93],
		TickSize:      int64(le.Uint64(b[94:])),
		LotSize:       le.Uint64(b[102:]),
		ContractValue: le.Uint64(b[110:]),
		Expiry:        le.Uint64(b[118:]),
		SettleType:    b[126],
		PriceBound:    b[127],
		ManifestSeq:   le.Uint16(b[128:]),
	}
	copy(m.Symbol[:], b[10:74])
	copy(m.Leg1[:], b[74:82])
	copy(m.Leg2[:], b[82:90])
	return m, nil
}

// Quote (0x03, 60 bytes, top-of-book feed) is the full two-sided best bid and offer. A gone side has
// price and quantity 0 and its gone flag set.
type Quote struct {
	InstrumentID    uint32
	SourceID        uint16
	UpdateFlags     uint8
	SourceTimestamp uint64
	BidPrice        int64
	BidQuantity     uint64
	AskPrice        int64
	AskQuantity     uint64
	BidSourceCount  uint16
	AskSourceCount  uint16
	VenueUpdateID   uint32
}

func (Quote) Type() uint8 { return TypeQuote }

// DecodeQuote decodes a Quote message, header included.
func DecodeQuote(b []byte) (Quote, error) {
	if err := check(b, TypeQuote, LenQuote); err != nil {
		return Quote{}, err
	}
	return Quote{
		InstrumentID:    le.Uint32(b[4:]),
		SourceID:        le.Uint16(b[8:]),
		UpdateFlags:     b[10],
		SourceTimestamp: le.Uint64(b[12:]),
		BidPrice:        int64(le.Uint64(b[20:])),
		BidQuantity:     le.Uint64(b[28:]),
		AskPrice:        int64(le.Uint64(b[36:])),
		AskQuantity:     le.Uint64(b[44:]),
		BidSourceCount:  le.Uint16(b[52:]),
		AskSourceCount:  le.Uint16(b[54:]),
		VenueUpdateID:   le.Uint32(b[56:]),
	}, nil
}

// Trade (0x04, 52 bytes) is the venue-level trade summary.
type Trade struct {
	InstrumentID     uint32
	SourceID         uint16
	AggressorSide    uint8
	TradeFlags       uint8
	SourceTimestamp  uint64
	TradePrice       int64
	TradeQuantity    uint64
	TradeID          uint64
	CumulativeVolume uint64
}

func (Trade) Type() uint8 { return TypeTrade }

// DecodeTrade decodes a Trade message, header included.
func DecodeTrade(b []byte) (Trade, error) {
	if err := check(b, TypeTrade, LenTrade); err != nil {
		return Trade{}, err
	}
	return Trade{
		InstrumentID:     le.Uint32(b[4:]),
		SourceID:         le.Uint16(b[8:]),
		AggressorSide:    b[10],
		TradeFlags:       b[11],
		SourceTimestamp:  le.Uint64(b[12:]),
		TradePrice:       int64(le.Uint64(b[20:])),
		TradeQuantity:    le.Uint64(b[28:]),
		TradeID:          le.Uint64(b[36:]),
		CumulativeVolume: le.Uint64(b[44:]),
	}, nil
}

// EndOfSession (0x06, 12 bytes): no more data on this channel for the session.
type EndOfSession struct {
	Timestamp uint64
}

func (EndOfSession) Type() uint8 { return TypeEndOfSession }

// DecodeEndOfSession decodes an EndOfSession message, header included.
func DecodeEndOfSession(b []byte) (EndOfSession, error) {
	if err := check(b, TypeEndOfSession, LenEndOfSession); err != nil {
		return EndOfSession{}, err
	}
	return EndOfSession{Timestamp: le.Uint64(b[4:])}, nil
}

// ManifestSummary (0x07, 24 bytes) summarizes the published instrument set on refdata.
type ManifestSummary struct {
	ChannelID       uint8
	Valid           uint8
	ManifestSeq     uint16
	InstrumentCount uint32
	Timestamp       uint64
}

func (ManifestSummary) Type() uint8 { return TypeManifestSummary }

// DecodeManifestSummary decodes a ManifestSummary message, header included.
func DecodeManifestSummary(b []byte) (ManifestSummary, error) {
	if err := check(b, TypeManifestSummary, LenManifestSummary); err != nil {
		return ManifestSummary{}, err
	}
	return ManifestSummary{
		ChannelID:       b[4],
		Valid:           b[5],
		ManifestSeq:     le.Uint16(b[8:]),
		InstrumentCount: le.Uint32(b[12:]),
		Timestamp:       le.Uint64(b[16:]),
	}, nil
}

// Liquidation (0x08, 48 bytes) annotates the Trade with the same Trade ID in the same frame.
type Liquidation struct {
	InstrumentID     uint32
	SourceID         uint16
	LiquidationFlags uint8
	Method           uint8
	TradeID          uint64
	MarkPrice        int64
	LiquidatedUser   [20]byte
}

func (Liquidation) Type() uint8 { return TypeLiquidation }

// DecodeLiquidation decodes a Liquidation message, header included.
func DecodeLiquidation(b []byte) (Liquidation, error) {
	if err := check(b, TypeLiquidation, LenLiquidation); err != nil {
		return Liquidation{}, err
	}
	m := Liquidation{
		InstrumentID:     le.Uint32(b[4:]),
		SourceID:         le.Uint16(b[8:]),
		LiquidationFlags: b[10],
		Method:           b[11],
		TradeID:          le.Uint64(b[12:]),
		MarkPrice:        int64(le.Uint64(b[20:])),
	}
	copy(m.LiquidatedUser[:], b[28:48])
	return m, nil
}

// OrderAdd (0x10, 52 bytes): a new resting order entered the book.
type OrderAdd struct {
	InstrumentID     uint32
	SourceID         uint16
	Side             uint8
	OrderFlags       uint8
	PerInstrumentSeq uint32
	OrderID          uint64
	EnterTimestamp   uint64
	Price            int64
	Quantity         uint64
}

func (OrderAdd) Type() uint8 { return TypeOrderAdd }

// DecodeOrderAdd decodes an OrderAdd message, header included.
func DecodeOrderAdd(b []byte) (OrderAdd, error) {
	if err := check(b, TypeOrderAdd, LenOrderAdd); err != nil {
		return OrderAdd{}, err
	}
	return OrderAdd{
		InstrumentID:     le.Uint32(b[4:]),
		SourceID:         le.Uint16(b[8:]),
		Side:             b[10],
		OrderFlags:       b[11],
		PerInstrumentSeq: le.Uint32(b[12:]),
		OrderID:          le.Uint64(b[16:]),
		EnterTimestamp:   le.Uint64(b[24:]),
		Price:            int64(le.Uint64(b[32:])),
		Quantity:         le.Uint64(b[40:]),
	}, nil
}

// OrderCancel (0x11, 32 bytes): a resting order left the book without further execution.
type OrderCancel struct {
	InstrumentID     uint32
	SourceID         uint16
	Reason           uint8
	PerInstrumentSeq uint32
	OrderID          uint64
	Timestamp        uint64
}

func (OrderCancel) Type() uint8 { return TypeOrderCancel }

// DecodeOrderCancel decodes an OrderCancel message, header included.
func DecodeOrderCancel(b []byte) (OrderCancel, error) {
	if err := check(b, TypeOrderCancel, LenOrderCancel); err != nil {
		return OrderCancel{}, err
	}
	return OrderCancel{
		InstrumentID:     le.Uint32(b[4:]),
		SourceID:         le.Uint16(b[8:]),
		Reason:           b[10],
		PerInstrumentSeq: le.Uint32(b[12:]),
		OrderID:          le.Uint64(b[16:]),
		Timestamp:        le.Uint64(b[24:]),
	}, nil
}

// OrderExecute (0x12, 56 bytes): a resting order was hit by an aggressor.
type OrderExecute struct {
	InstrumentID     uint32
	SourceID         uint16
	AggressorSide    uint8
	ExecFlags        uint8
	PerInstrumentSeq uint32
	OrderID          uint64
	TradeID          uint64
	Timestamp        uint64
	ExecPrice        int64
	ExecQuantity     uint64
}

func (OrderExecute) Type() uint8 { return TypeOrderExecute }

// DecodeOrderExecute decodes an OrderExecute message, header included.
func DecodeOrderExecute(b []byte) (OrderExecute, error) {
	if err := check(b, TypeOrderExecute, LenOrderExecute); err != nil {
		return OrderExecute{}, err
	}
	return OrderExecute{
		InstrumentID:     le.Uint32(b[4:]),
		SourceID:         le.Uint16(b[8:]),
		AggressorSide:    b[10],
		ExecFlags:        b[11],
		PerInstrumentSeq: le.Uint32(b[12:]),
		OrderID:          le.Uint64(b[16:]),
		TradeID:          le.Uint64(b[24:]),
		Timestamp:        le.Uint64(b[32:]),
		ExecPrice:        int64(le.Uint64(b[40:])),
		ExecQuantity:     le.Uint64(b[48:]),
	}, nil
}

// BatchBoundary (0x13, 16 bytes) closes an atomic batch; for Hyperliquid, one block.
type BatchBoundary struct {
	BatchID   uint32
	BatchTime uint64
}

func (BatchBoundary) Type() uint8 { return TypeBatchBoundary }

// DecodeBatchBoundary decodes a BatchBoundary message, header included.
func DecodeBatchBoundary(b []byte) (BatchBoundary, error) {
	if err := check(b, TypeBatchBoundary, LenBatchBoundary); err != nil {
		return BatchBoundary{}, err
	}
	return BatchBoundary{BatchID: le.Uint32(b[4:]), BatchTime: le.Uint64(b[8:])}, nil
}

// InstrumentReset (0x14, 28 bytes) discards one instrument's state until a snapshot anchored at
// NewAnchorSeq arrives.
type InstrumentReset struct {
	InstrumentID uint32
	Reason       uint8
	NewAnchorSeq uint64
	Timestamp    uint64
}

func (InstrumentReset) Type() uint8 { return TypeInstrumentReset }

// DecodeInstrumentReset decodes an InstrumentReset message, header included.
func DecodeInstrumentReset(b []byte) (InstrumentReset, error) {
	if err := check(b, TypeInstrumentReset, LenInstrumentReset); err != nil {
		return InstrumentReset{}, err
	}
	return InstrumentReset{
		InstrumentID: le.Uint32(b[4:]),
		Reason:       b[8],
		NewAnchorSeq: le.Uint64(b[12:]),
		Timestamp:    le.Uint64(b[20:]),
	}, nil
}

// SnapshotBegin (0x20, 36 bytes) opens a per-instrument snapshot group.
type SnapshotBegin struct {
	InstrumentID      uint32
	AnchorSeq         uint64
	TotalOrders       uint32
	SnapshotID        uint32
	LastInstrumentSeq uint32
	Timestamp         uint64
}

func (SnapshotBegin) Type() uint8 { return TypeSnapshotBegin }

// DecodeSnapshotBegin decodes a SnapshotBegin message, header included.
func DecodeSnapshotBegin(b []byte) (SnapshotBegin, error) {
	if err := check(b, TypeSnapshotBegin, LenSnapshotBegin); err != nil {
		return SnapshotBegin{}, err
	}
	return SnapshotBegin{
		InstrumentID:      le.Uint32(b[4:]),
		AnchorSeq:         le.Uint64(b[8:]),
		TotalOrders:       le.Uint32(b[16:]),
		SnapshotID:        le.Uint32(b[20:]),
		LastInstrumentSeq: le.Uint32(b[24:]),
		Timestamp:         le.Uint64(b[28:]),
	}, nil
}

// SnapshotOrder (0x21, 44 bytes) is one resting order of the open snapshot group.
type SnapshotOrder struct {
	SnapshotID     uint32
	OrderID        uint64
	Side           uint8
	OrderFlags     uint8
	EnterTimestamp uint64
	Price          int64
	Quantity       uint64
}

func (SnapshotOrder) Type() uint8 { return TypeSnapshotOrder }

// DecodeSnapshotOrder decodes a SnapshotOrder message, header included.
func DecodeSnapshotOrder(b []byte) (SnapshotOrder, error) {
	if err := check(b, TypeSnapshotOrder, LenSnapshotOrder); err != nil {
		return SnapshotOrder{}, err
	}
	return SnapshotOrder{
		SnapshotID:     le.Uint32(b[4:]),
		OrderID:        le.Uint64(b[8:]),
		Side:           b[16],
		OrderFlags:     b[17],
		EnterTimestamp: le.Uint64(b[20:]),
		Price:          int64(le.Uint64(b[28:])),
		Quantity:       le.Uint64(b[36:]),
	}, nil
}

// SnapshotEnd (0x22, 20 bytes) closes a per-instrument snapshot group.
type SnapshotEnd struct {
	InstrumentID uint32
	AnchorSeq    uint64
	SnapshotID   uint32
}

func (SnapshotEnd) Type() uint8 { return TypeSnapshotEnd }

// DecodeSnapshotEnd decodes a SnapshotEnd message, header included.
func DecodeSnapshotEnd(b []byte) (SnapshotEnd, error) {
	if err := check(b, TypeSnapshotEnd, LenSnapshotEnd); err != nil {
		return SnapshotEnd{}, err
	}
	return SnapshotEnd{
		InstrumentID: le.Uint32(b[4:]),
		AnchorSeq:    le.Uint64(b[8:]),
		SnapshotID:   le.Uint32(b[16:]),
	}, nil
}

// Decode decodes any known message into its struct. It allocates (the interface value), so hot paths
// should switch on the type and call the specific Decode* function instead. An unknown type returns
// (nil, nil).
func Decode(b []byte) (Message, error) {
	if len(b) < MsgHeaderLen {
		return nil, ErrMessageTruncated
	}
	var (
		m   Message
		err error
	)
	switch b[0] {
	case TypeHeartbeat:
		m, err = DecodeHeartbeat(b)
	case TypeInstrumentDefinition:
		m, err = DecodeInstrumentDefinition(b)
	case TypeQuote:
		m, err = DecodeQuote(b)
	case TypeTrade:
		m, err = DecodeTrade(b)
	case TypeEndOfSession:
		m, err = DecodeEndOfSession(b)
	case TypeManifestSummary:
		m, err = DecodeManifestSummary(b)
	case TypeLiquidation:
		m, err = DecodeLiquidation(b)
	case TypeOrderAdd:
		m, err = DecodeOrderAdd(b)
	case TypeOrderCancel:
		m, err = DecodeOrderCancel(b)
	case TypeOrderExecute:
		m, err = DecodeOrderExecute(b)
	case TypeBatchBoundary:
		m, err = DecodeBatchBoundary(b)
	case TypeInstrumentReset:
		m, err = DecodeInstrumentReset(b)
	case TypeSnapshotBegin:
		m, err = DecodeSnapshotBegin(b)
	case TypeSnapshotOrder:
		m, err = DecodeSnapshotOrder(b)
	case TypeSnapshotEnd:
		m, err = DecodeSnapshotEnd(b)
	default:
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return m, nil
}
