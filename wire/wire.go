// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire

import (
	"encoding/binary"
	"errors"
)

// Frame-level constants.
const (
	MagicMBO       uint16 = 0x4444 // market by order
	MagicTOB       uint16 = 0x445A // top of book
	SchemaVersion  uint8  = 3
	FrameHeaderLen        = 24
	MaxFrameLen           = 1232
	MsgHeaderLen          = 4
	MaxMsgCount           = 255

	// FlagSnapshot is bit 0 of the message header Flags, set on every message on the snapshot port.
	FlagSnapshot uint16 = 0x0001
)

// Port is a stream within a channel. Values match the container port byte.
type Port uint8

// Port roles.
const (
	PortMktdata  Port = 0
	PortRefdata  Port = 1
	PortSnapshot Port = 2
)

// NumPorts is the number of port roles per channel.
const NumPorts = 3

// String returns the port's name.
func (p Port) String() string {
	switch p {
	case PortMktdata:
		return "mktdata"
	case PortRefdata:
		return "refdata"
	case PortSnapshot:
		return "snapshot"
	default:
		return "unknown"
	}
}

// Valid reports whether p is one of the three port roles.
func (p Port) Valid() bool { return p <= PortSnapshot }

// Message type IDs.
const (
	TypeHeartbeat            uint8 = 0x01
	TypeInstrumentDefinition uint8 = 0x02
	TypeQuote                uint8 = 0x03
	TypeTrade                uint8 = 0x04
	TypeEndOfSession         uint8 = 0x06
	TypeManifestSummary      uint8 = 0x07
	TypeLiquidation          uint8 = 0x08
	TypeOrderAdd             uint8 = 0x10
	TypeOrderCancel          uint8 = 0x11
	TypeOrderExecute         uint8 = 0x12
	TypeBatchBoundary        uint8 = 0x13
	TypeInstrumentReset      uint8 = 0x14
	TypeSnapshotBegin        uint8 = 0x20
	TypeSnapshotOrder        uint8 = 0x21
	TypeSnapshotEnd          uint8 = 0x22
)

// Message lengths in bytes, header included.
const (
	LenHeartbeat            = 16
	LenInstrumentDefinition = 130
	LenQuote                = 60
	LenTrade                = 52
	LenEndOfSession         = 12
	LenManifestSummary      = 24
	LenLiquidation          = 48
	LenOrderAdd             = 52
	LenOrderCancel          = 32
	LenOrderExecute         = 56
	LenBatchBoundary        = 16
	LenInstrumentReset      = 28
	LenSnapshotBegin        = 36
	LenSnapshotOrder        = 44
	LenSnapshotEnd          = 20
)

// MessageLen returns the fixed length of a known message type, or 0 for an unknown one.
func MessageLen(typ uint8) int {
	switch typ {
	case TypeHeartbeat:
		return LenHeartbeat
	case TypeInstrumentDefinition:
		return LenInstrumentDefinition
	case TypeQuote:
		return LenQuote
	case TypeTrade:
		return LenTrade
	case TypeEndOfSession:
		return LenEndOfSession
	case TypeManifestSummary:
		return LenManifestSummary
	case TypeLiquidation:
		return LenLiquidation
	case TypeOrderAdd:
		return LenOrderAdd
	case TypeOrderCancel:
		return LenOrderCancel
	case TypeOrderExecute:
		return LenOrderExecute
	case TypeBatchBoundary:
		return LenBatchBoundary
	case TypeInstrumentReset:
		return LenInstrumentReset
	case TypeSnapshotBegin:
		return LenSnapshotBegin
	case TypeSnapshotOrder:
		return LenSnapshotOrder
	case TypeSnapshotEnd:
		return LenSnapshotEnd
	default:
		return 0
	}
}

// Side values for OrderAdd and SnapshotOrder.
const (
	SideBid uint8 = 0
	SideAsk uint8 = 1
)

// Aggressor Side values for Trade and OrderExecute.
const (
	AggressorUnknown uint8 = 0
	AggressorBuy     uint8 = 1
	AggressorSell    uint8 = 2
)

// Quote Update Flags bits.
const (
	QuoteBidUpdated uint8 = 1 << 0
	QuoteAskUpdated uint8 = 1 << 1
	QuoteBidGone    uint8 = 1 << 2
	QuoteAskGone    uint8 = 1 << 3
)

// Order Flags bits.
const (
	OrderFlagPostOnly   uint8 = 1 << 0
	OrderFlagReduceOnly uint8 = 1 << 1
	OrderFlagHidden     uint8 = 1 << 2
	OrderFlagStop       uint8 = 1 << 3
	OrderFlagTwapChild  uint8 = 1 << 4
)

// Exec Flags bits.
const (
	ExecFlagFullFill  uint8 = 1 << 0
	ExecFlagSelfMatch uint8 = 1 << 1
)

// Cancel Reason values.
const (
	CancelUnknown       uint8 = 0
	CancelUser          uint8 = 1
	CancelVenueExpire   uint8 = 2
	CancelSelfTrade     uint8 = 3
	CancelMargin        uint8 = 4
	CancelRiskLimit     uint8 = 5
	CancelSiblingFilled uint8 = 6
	CancelOther         uint8 = 255
)

// Reset Reason values for InstrumentReset.
const (
	ResetUnspecified            uint8 = 0
	ResetPublisherInconsistency uint8 = 1
	ResetVenueResync            uint8 = 2
	ResetUpstreamGap            uint8 = 3
	ResetOther                  uint8 = 255
)

// Asset Class values.
const (
	AssetClassUnknown          uint8 = 0
	AssetClassCryptoSpot       uint8 = 1
	AssetClassPerpetualFuture  uint8 = 5
	AssetClassDatedFuture      uint8 = 6
	MarketModelUnknown         uint8 = 0
	MarketModelCLOB            uint8 = 1
	MarketModelAMM             uint8 = 2
	LiquidationFlagShortSide   uint8 = 1 << 0
	LiquidationFlagADL         uint8 = 1 << 1
	LiquidationMethodMarket    uint8 = 0
	LiquidationMethodBackstop  uint8 = 1
	LiquidationMethodUnknown   uint8 = 0xFF
	ManifestValid              uint8 = 1
	ManifestInvalid            uint8 = 0
	SettleTypeNotApplicable    uint8 = 0
	SettleTypeCash             uint8 = 1
	PriceBoundUnbounded        uint8 = 0
	PriceBoundNonNegativeOnly  uint8 = 2
	PriceBoundBoundedZeroToOne uint8 = 1
)

// Decoding errors. They are sentinels so the decode path never allocates.
var (
	ErrShortFrame       = errors.New("wire: frame shorter than header")
	ErrBadMagic         = errors.New("wire: bad magic")
	ErrSchemaVersion    = errors.New("wire: unsupported schema version")
	ErrFrameLength      = errors.New("wire: frame length does not match datagram")
	ErrFrameTooLong     = errors.New("wire: frame exceeds 1232 bytes")
	ErrMessageTruncated = errors.New("wire: message runs past end of frame")
	ErrMessageLength    = errors.New("wire: message length shorter than its layout")
	ErrWrongType        = errors.New("wire: message type does not match decoder")
	ErrContainer        = errors.New("wire: malformed container")
)

var le = binary.LittleEndian

// MessageFlags returns the Flags field of an encoded message (at least 4 bytes).
func MessageFlags(msg []byte) uint16 { return le.Uint16(msg[2:4]) }

// Text returns the text of a fixed char[N] field: everything before the first NUL.
func Text(b []byte) string {
	for i, c := range b {
		if c == 0 {
			return string(b[:i])
		}
	}
	return string(b)
}
