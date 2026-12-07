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

// DingTalkVideoDocuments looks up node IDs in the caller's authorized KB. A
// node may have been published by multiple data sources; verify each separate
// receipt, and leave ambiguous matches for the caller to discard.
func (s *KnowledgeInputProvenanceStore) DingTalkVideoDocuments(ctx context.Context, tenant uint64, kb string, nodes []string) ([]*types.Knowledge, error) {
	if len(nodes) == 0 || len(nodes) > 30 || tenant == 0 || kb == "" {
		return nil, nil
	}
	var docs []*types.Knowledge
	err := s.db.WithContext(ctx).Model(&types.Knowledge{}).
		Joins("JOIN dingtalk_document_publications p ON p.knowledge_id = knowledges.id AND p.tenant_id = knowledges.tenant_id AND p.knowledge_base_id = knowledges.knowledge_base_id").
		Where("p.tenant_id = ? AND p.knowledge_base_id = ? AND NOT p.tombstone AND p.external_id IN ?", tenant, kb, nodes).
		Where("knowledges.channel = ? AND knowledges.parse_status = ?", types.ChannelDingtalk, types.ParseStatusCompleted).
		Limit(121).Find(&docs).Error
	if err != nil {
		return nil, err
	}
	if len(docs) > 120 {
		return nil, ErrKnowledgeInputChanged
	}
	result := make([]*types.Knowledge, 0, len(docs))
	for _, doc := range docs {
		_, node, _, err := s.dingTalkPlaybackSource(ctx, doc)
		if err == nil && node == doc.GetMetadata()["external_id"] {
			result = append(result, doc)
		}
	}
	return result, nil
}
