package model

import (
	"errors"
	"fmt"
	"time"
)

type RawEvent struct {
	EventID        string    `json:"event_id"`
	UserID         string    `json:"user_id"`
	Amount         float64   `json:"amount"`
	EventTimestamp time.Time `json:"event_timestamp"`
}

func (e RawEvent) Validate() error {
	if e.UserID == "" {
		return errors.New("user_id vacío")
	}
	if e.EventTimestamp.IsZero() {
		return errors.New("event_timestamp vacío")
	}
	return nil
}

type FeatureVector struct {
	FeatureView      string             `json:"feature_view"`
	Version          int                `json:"version"`
	EntityKey        string             `json:"entity_key"`
	EntityID         string             `json:"entity_id"`
	EventTimestamp   time.Time          `json:"event_timestamp"`
	CreatedTimestamp time.Time          `json:"created_timestamp"`
	Features         map[string]float64 `json:"features"`
}

func (v FeatureVector) Validate() error {
	switch {
	case v.FeatureView == "":
		return errors.New("feature_view vacío")
	case v.Version <= 0:
		return errors.New("version inválida")
	case v.EntityKey == "":
		return errors.New("entity_key vacío")
	case v.EntityID == "":
		return errors.New("entity_id vacío")
	case v.EventTimestamp.IsZero():
		return errors.New("event_timestamp vacío")
	case len(v.Features) == 0:
		return errors.New("features vacío")
	}
	return nil
}

func (v FeatureVector) OnlineKey() string {
	return fmt.Sprintf("fv:%s:%d:%s", v.FeatureView, v.Version, v.EntityID)
}
