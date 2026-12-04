package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"

	"github.com/Tencent/WeKnora/internal/application/repository"
	"github.com/Tencent/WeKnora/internal/datasource/connector/dingtalk"
	"github.com/Tencent/WeKnora/internal/infrastructure/adocmedia"
	"github.com/Tencent/WeKnora/internal/types"
)

func (s *knowledgeService) priorDingTalkGallery(
	store *repository.KnowledgeInputProvenanceStore, kb *types.KnowledgeBase,
) dingtalk.PriorGalleryReader {
	return func(ctx context.Context, doc, workspace, resource string) (string, []types.ImageRef, error) {
		prior, err := store.PriorDingTalkMedia(ctx, doc, workspace, resource)
		if err != nil || prior == nil {
			return "", nil, err
		}
		if prior.FilePath == "" && prior.SHA256 == "" {
			return prior.ItemDigest, nil, nil
		}
		r, err := s.resolveFileServiceForPath(ctx, kb, prior.FilePath).GetFile(ctx, prior.FilePath)
		if err != nil {
			return "", nil, err
		}
		data, readErr := io.ReadAll(io.LimitReader(r, adocmedia.MaxBundleBytes+1))
		if err := errors.Join(readErr, r.Close()); err != nil {
			return "", nil, err
		}
		sum := sha256.Sum256(data)
		if len(data) > adocmedia.MaxBundleBytes || hex.EncodeToString(sum[:]) != prior.SHA256 {
			return "", nil, repository.ErrKnowledgeInputChanged
		}
		bundle, err := adocmedia.Decode(data)
		if err != nil {
			return "", nil, err
		}
		return prior.ItemDigest, bundle.ImageRefs, nil
	}
}
