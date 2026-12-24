package wal

import (
	"errors"
	"fmt"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

var allowedPKOIDs = map[uint32]bool{
	pgtype.Int2OID: true,
	pgtype.Int4OID: true,
	pgtype.Int8OID: true,
	pgtype.UUIDOID: true,
	pgtype.TextOID: true,
}

var errUnsupportedPKType = errors.New("relation: PK column OID not in allowed scalar set (int2/int4/int8/uuid/text)")

var errReplicaIdentity = errors.New("relation: REPLICA IDENTITY DEFAULT required")

var errCompositePK = errors.New("relation: composite PK not supported — single-column scalar PK required")

type relationInfo struct {
	Schema, Table string
	Name          string // what clients call the table: its alias, or Table
	PKCol         string
	Columns       []*pglogrepl.RelationMessageColumn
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

	// The flags below mark the replica identity. With USING INDEX it is another
	// column than the primary key, and clients always get the key.
	if msg.ReplicaIdentity != 'd' {
		return fmt.Errorf("%w: table %q", errReplicaIdentity, msg.Namespace+"."+msg.RelationName)
	}

	var pkCols []*pglogrepl.RelationMessageColumn
	for _, col := range msg.Columns {
		if col.Flags&0x01 != 0 {
			pkCols = append(pkCols, col)
		}
	}

	if len(pkCols) != 1 {
		return fmt.Errorf("%w: table %q has %d PK columns",
			errCompositePK, msg.Namespace+"."+msg.RelationName, len(pkCols))
	}

	pk := pkCols[0]
	if !allowedPKOIDs[pk.DataType] {
		return fmt.Errorf("%w: table %q column %q has OID %d",
			errUnsupportedPKType, msg.Namespace+"."+msg.RelationName, pk.Name, pk.DataType)
	}

	c.m[msg.RelationID] = &relationInfo{
		Schema:  msg.Namespace,
		Table:   msg.RelationName,
		Name:    name,
		PKCol:   pk.Name,
		Columns: msg.Columns,
	}
	return nil
}

func (c *relationCache) Get(oid uint32) (*relationInfo, bool) {
	info, ok := c.m[oid]
	return info, ok
}
