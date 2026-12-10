package service

import (
	"context"

	"github.com/Tencent/WeKnora/internal/types"
)

// DingTalkVideoForKnowledge resolves video locators through the original-input store.
func (s *knowledgeService) DingTalkVideoForKnowledge(
	ctx context.Context, k *types.Knowledge, key string,
) (string, error) {
	store, ok := s.knowledgeInputs.(interface {
		DingTalkVideoForKnowledge(context.Context, *types.Knowledge, string) (string, error)
	})
	if !ok {
		return "", types.ErrSourceLineageUnknown
	}
	return store.DingTalkVideoForKnowledge(ctx, k, key)
}

func (s *knowledgeService) DingTalkVideoDocuments(ctx context.Context, tenant uint64, kb string, nodes []string) ([]*types.Knowledge, error) {
	store, ok := s.knowledgeInputs.(interface {
		DingTalkVideoDocuments(context.Context, uint64, string, []string) ([]*types.Knowledge, error)
	})
	if !ok {
		return nil, types.ErrSourceLineageUnknown
	}
	return store.DingTalkVideoDocuments(ctx, tenant, kb, nodes)
}
