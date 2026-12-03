package repository

import (
	"context"

	"github.com/Tencent/WeKnora/internal/datasource/connector/dingtalk"
	"github.com/Tencent/WeKnora/internal/types"
	"gorm.io/gorm"
)

// dingTalkPlaybackSource binds the Knowledge ID to the current, receipt-backed
// publication. Client input and user-editable metadata cannot select a foreign source.
func (s *KnowledgeInputProvenanceStore) dingTalkPlaybackSource(
	ctx context.Context, k *types.Knowledge,
) (cfg *types.DataSourceConfig, node, revision string, err error) {
	if k == nil || k.Channel != types.ChannelDingtalk || k.ParseStatus != types.ParseStatusCompleted {
		return nil, "", "", ErrKnowledgeInputChanged
	}
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var p dingTalkPublication
		if err := tx.Where("tenant_id=? AND knowledge_base_id=? AND knowledge_id=? AND NOT tombstone",
			k.TenantID, k.KnowledgeBaseID, k.ID).Take(&p).Error; err != nil {
			return err
		}
		admission, err := loadDingTalkPublishedOriginal(tx, p)
		if err != nil {
			return err
		}
		if err := verifyDingTalkOriginalReceipt(tx, k, admission); err != nil {
			return err
		}
		var ds types.DataSource
		if err := tx.Where("id=? AND tenant_id=? AND knowledge_base_id=? AND type=? AND status NOT IN ?",
			p.DataSourceID, p.TenantID, p.KnowledgeBaseID, types.ConnectorTypeDingTalk,
			[]string{types.DataSourceStatusDeleted, types.DataSourceStatusPaused},
		).Take(&ds).Error; err != nil {
			return err
		}
		cfg, err = ds.ParseConfig()
		if err != nil {
			return err
		}
		// The publication's verified source id is immutable; its configuration
		// is checked again at response time if it changes during remote I/O.
		node = p.ExternalID
		revision, err = KnowledgeInputDigest([]any{p.Generation, p.ItemDigest, ds.Config})
		return err
	})
	return
}

// DingTalkVideoForKnowledge obtains a playback URL only for the visible publication.
func (s *KnowledgeInputProvenanceStore) DingTalkVideoForKnowledge(
	ctx context.Context, k *types.Knowledge, key string,
) (string, error) {
	cfg, node, revision, err := s.dingTalkPlaybackSource(ctx, k)
	if err != nil {
		return "", err
	}
	address, err := dingtalk.ResolvePublishedVideo(ctx, cfg, k, node, key)
	if err != nil {
		return "", err
	}
	_, _, after, err := s.dingTalkPlaybackSource(ctx, k)
	if err != nil || after != revision {
		return "", ErrKnowledgeInputChanged
	}
	return address, nil
}
