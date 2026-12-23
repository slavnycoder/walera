package wal

import (
	"errors"
	"fmt"

	"github.com/jackc/pglogrepl"
)

var allowedPKOIDs = map[uint32]bool{
	OIDInt2: true,
	OIDInt4: true,
	OIDInt8: true,
	OIDUUID: true,
	OIDText: true,
}

var errUnsupportedPKType = errors.New("relation: PK column OID not in allowed scalar set (int2/int4/int8/uuid/text)")

var errCompositePK = errors.New("relation: composite PK not supported — single-column scalar PK required")

type relationInfo struct {
	OID uint32

	Schema string

	Table string

	// Name is what clients call the table: its alias, or Table.
	Name string

	PKCols []string

	PKColOID uint32

	Columns []*pglogrepl.RelationMessageColumn
}

var errNameTaken = errors.New("relation: the table's name is the alias of another table")

type relationCache struct {
	m       map[uint32]*relationInfo
	aliases Aliases
}

func newRelationCache(aliases Aliases) *relationCache {
	return &relationCache{m: make(map[uint32]*relationInfo), aliases: aliases}
}

func (c *relationCache) Update(msg *pglogrepl.RelationMessage) error {
	// Rows that follow use the new layout, even when it is rejected below.
	delete(c.m, msg.RelationID)

	// Checked at startup too, but the publication can change while Walera runs.
	name, ok := c.aliases.publicName(msg.Namespace, msg.RelationName)
	if !ok {
		return errNameTaken
	}

	var pkCols []*pglogrepl.RelationMessageColumn
	for _, col := range msg.Columns {
		if col.Flags&0x01 != 0 {
			pkCols = append(pkCols, col)
		}
	}

	if len(pkCols) > 1 {
		return fmt.Errorf("%w: table %q has %d PK columns",
			errCompositePK, msg.Namespace+"."+msg.RelationName, len(pkCols))
	}

	if len(pkCols) == 0 {
		return fmt.Errorf("%w: table %q has no PK column flagged (check REPLICA IDENTITY)",
			errCompositePK, msg.Namespace+"."+msg.RelationName)
	}

	pk := pkCols[0]
	if !allowedPKOIDs[pk.DataType] {
		return fmt.Errorf("%w: table %q column %q has OID %d",
			errUnsupportedPKType, msg.Namespace+"."+msg.RelationName, pk.Name, pk.DataType)
	}

	pkColNames := make([]string, len(pkCols))
	for i, col := range pkCols {
		pkColNames[i] = col.Name
	}

	info := &relationInfo{
		OID:      msg.RelationID,
		Schema:   msg.Namespace,
		Table:    msg.RelationName,
		Name:     name,
		PKCols:   pkColNames,
		PKColOID: pk.DataType,
		Columns:  msg.Columns,
	}

	c.m[msg.RelationID] = info
	return nil
}

func (c *relationCache) Get(oid uint32) (*relationInfo, bool) {
	info, ok := c.m[oid]
	return info, ok
}
