package repository

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/utils"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// DingTalkMediaGrant is encrypted as a whole, including the in-progress consent.
type DingTalkMediaGrant struct {
	Tenant                         uint64
	Source, KB, ClientID, Operator string
	Access, Refresh                string
	Expires                        time.Time
	Reauthorize                    bool
	PendingDigest, PendingActor    string
	PendingUntil                   time.Time
}

type mediaGrantRow struct {
	SourceID string `gorm:"primaryKey"`
	Sealed   string
}

func (mediaGrantRow) TableName() string { return "dingtalk_media_grants" }

// WithDingTalkMediaGrant serializes consent and rotating refresh grants across
// workers. Locking the parent handles the initially absent grant as well.
func (s *KnowledgeInputProvenanceStore) WithDingTalkMediaGrant(ctx context.Context, ds *types.DataSource,
	fn func(*DingTalkMediaGrant, string) (bool, error),
) error {
	if s == nil || ds == nil {
		return errors.New("DingTalk media authorization store unavailable")
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// SQLite ignores FOR UPDATE. Acquire its write reservation before any
		// provider call so two refreshers cannot exchange the same token.
		if tx.Name() == "sqlite" {
			if err := tx.Exec("UPDATE dingtalk_media_grants SET sealed = sealed WHERE 0").Error; err != nil {
				return err
			}
		}
		var live types.DataSource
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND type = ?",
				ds.ID, ds.TenantID, ds.KnowledgeBaseID, types.ConnectorTypeDingTalk).Take(&live).Error
		if err != nil {
			return err
		}
		cfg, err := live.ParseConfig()
		if err != nil {
			return err
		}
		if cfg == nil {
			return errors.New("钉钉数据源缺少配置")
		}
		client, _ := cfg.Credentials["client_id"].(string)
		operator, _ := cfg.Credentials["operator_id"].(string)
		secret, _ := cfg.Credentials["client_secret"].(string)
		client, operator = strings.TrimSpace(client), strings.TrimSpace(operator)
		if client == "" || operator == "" || secret == "" {
			return errors.New("钉钉数据源缺少应用或操作人配置")
		}
		fresh := DingTalkMediaGrant{
			Source: ds.ID, Tenant: ds.TenantID, KB: ds.KnowledgeBaseID,
			ClientID: client, Operator: operator,
		}
		var row mediaGrantRow
		err = tx.Where("source_id = ?", ds.ID).Take(&row).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		key := utils.GetAESKey()
		if err == nil {
			if key == nil || !strings.HasPrefix(row.Sealed, utils.EncPrefix) {
				return errors.New("无法解密钉钉媒体授权")
			}
			raw, err := utils.DecryptAESGCM(row.Sealed, key)
			if err != nil {
				return err
			}
			var saved DingTalkMediaGrant
			if err = json.Unmarshal([]byte(raw), &saved); err != nil {
				return err
			}
			if saved.Source == fresh.Source && saved.Tenant == fresh.Tenant && saved.KB == fresh.KB &&
				saved.ClientID == client && saved.Operator == operator {
				fresh = saved
			}
		}
		changed, err := fn(&fresh, secret)
		if err != nil || !changed {
			return err
		}
		if key == nil {
			return errors.New("钉钉媒体授权需要有效的 SYSTEM_AES_KEY")
		}
		raw, err := json.Marshal(fresh)
		if err != nil {
			return err
		}
		sealed, err := utils.EncryptAESGCM(string(raw), key)
		if err != nil {
			return err
		}
		return tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "source_id"}},
			DoUpdates: clause.AssignmentColumns([]string{"sealed"}),
		}).Create(&mediaGrantRow{SourceID: ds.ID, Sealed: sealed}).Error
	})
}
