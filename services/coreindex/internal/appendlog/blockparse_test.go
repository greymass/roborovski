package appendlog

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestParseBlockMetadata(t *testing.T) {
	buf := new(bytes.Buffer)
	binary.Write(buf, binary.LittleEndian, uint32(12345))
	binary.Write(buf, binary.LittleEndian, uint32(1000000))
	buf.Write(make([]byte, 32))
	binary.Write(buf, binary.LittleEndian, uint64(99999))
	buf.WriteByte(10)

	meta := parseBlockMetadata(buf.Bytes())

	if meta == nil {
		t.Fatal("parseBlockMetadata returned nil")
	}
	if meta.BlockNum != 12345 {
		t.Errorf("BlockNum = %d, expected 12345", meta.BlockNum)
	}
	if meta.MaxGlobInBlock != 99999 {
		t.Errorf("MaxGlobInBlock = %d, expected 99999", meta.MaxGlobInBlock)
	}
	if meta.MinGlobInBlock != 99989 {
		t.Errorf("MinGlobInBlock = %d, expected 99989", meta.MinGlobInBlock)
	}
}

func TestParseBlockMetadataTooShort(t *testing.T) {
	data := make([]byte, 20)
	meta := parseBlockMetadata(data)
	if meta != nil {
		t.Error("Expected nil for short data")
	}
}
