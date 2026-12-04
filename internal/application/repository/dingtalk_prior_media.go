package repository

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Tencent/WeKnora/internal/datasource/connector/dingtalk"
	"github.com/Tencent/WeKnora/internal/infrastructure/adocmedia"
	"github.com/Tencent/WeKnora/internal/types"
	"gorm.io/gorm"
)

// DingTalkPriorMedia identifies a local bundle. The reader verifies SHA256,
// and the publisher checks ItemDigest again before replacing the publication.
type DingTalkPriorMedia struct{ FilePath, SHA256, ItemDigest string }

// PriorDingTalkMedia only accepts the same admitted, still-selected source in
// the current running fetch. A tombstoned publication cannot donate images.
func (s *KnowledgeInputProvenanceStore) PriorDingTalkMedia(
	ctx context.Context, external, workspace, resource string,
) (*DingTalkPriorMedia, error) {
	f, ok := ctx.Value(dingTalkFetchKey{}).(dingTalkFetch)
	if !ok {
		return nil, types.ErrSourceLineageUnknown
	}
	var prior *DingTalkPriorMedia
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := checkDingTalkRun(tx, f); err != nil {
			return err
		}
		var p dingTalkPublication
		err := tx.Where("tenant_id=? AND knowledge_base_id=? AND data_source_id=? AND external_id=? AND NOT tombstone",
			f.Tenant, f.KB, f.Source, external).Take(&p).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		a, err := loadDingTalkPublishedOriginal(tx, p)
		if err != nil {
			return err
		}
		var k types.Knowledge
		err = tx.Where("tenant_id=? AND knowledge_base_id=? AND id=?", f.Tenant, f.KB, p.KnowledgeID).Take(&k).Error
		if err != nil {
			return err
		}
		if k.FileType != adocmedia.Extension {
			return nil
		}
		if err := verifyDingTalkOriginalReceipt(tx, &k, a); err != nil {
			return err
		}
		root, err := knowledgeRootDigest(&k)
		if err != nil || root != a.RootDigest {
			return ErrKnowledgeInputChanged
		}
		var r dingTalkOriginalReceipt
		if err := tx.Where("admission_id=?", a.AdmissionID).Take(&r).Error; err != nil {
			return err
		}
		var fact dingtalk.OriginalFetchedArtifactInput
		if err := json.Unmarshal([]byte(r.Facts), &fact); err != nil {
			return err
		}
		ds := types.DataSource{Type: types.ConnectorTypeDingTalk, Config: f.Config}
		cfg, err := ds.ParseConfig()
		if err != nil {
			return err
		}
		if fact.WorkspaceID != workspace || fact.ResourceID != resource ||
			dingtalk.VerifyOriginalArtifactConfiguration(cfg, fact) != nil {
			// The publication identity is verified, but this fetch may no longer
			// reuse its bytes. Return only the compare-and-swap fence.
			prior = &DingTalkPriorMedia{ItemDigest: p.ItemDigest}
			return nil
		}
		prior = &DingTalkPriorMedia{FilePath: k.FilePath, SHA256: fact.ArtifactSHA256, ItemDigest: fact.ItemDigest}
		return nil
	})
	return prior, err
}
