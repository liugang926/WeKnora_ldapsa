package tools

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/stretchr/testify/require"
)

// The installer engine publishes tool results through the SourceLineageTool
// adapter. These two writers must implement it, or the turn treats their
// output as an unaccounted producer and refuses to publish.
var (
	_ SourceLineageTool = (*WriteSkillFileTool)(nil)
	_ SourceLineageTool = (*EditSkillFileTool)(nil)
)

func TestWriteSkillFileExecuteSourceLineageReturnsAReceipt(t *testing.T) {
	store := &fakeSkillFileStore{}
	tool := NewWriteSkillFileTool(store, testSkillDir)

	result, err := tool.ExecuteSourceLineage(
		sandboxFileTestContext(),
		mustWriteSandboxArgs("SKILL.md", "# skill\n"),
	)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.True(t, result.Success, result.Error)
	require.NotNil(t, result.SourceLineage)
	require.NoError(t, result.SourceLineage.RequireComplete())
	require.Empty(t, result.SourceLineage.Sources,
		"the sandbox is the authorization boundary, not a controlled source")
	require.Equal(t, []string{testSkillDir + "/SKILL.md"}, store.writes)
}

func TestEditSkillFileExecuteSourceLineageReturnsAReceipt(t *testing.T) {
	store := &fakeSkillFileStore{existing: map[string][]byte{
		testSkillDir + "/SKILL.md": []byte("old line\n"),
	}}
	tool := NewEditSkillFileTool(store, testSkillDir)

	args, err := json.Marshal(map[string]any{
		"path":       "SKILL.md",
		"old_string": "old line",
		"new_string": "new line",
	})
	require.NoError(t, err)

	result, execErr := tool.ExecuteSourceLineage(sandboxFileTestContext(), args)
	require.NoError(t, execErr)
	require.NotNil(t, result)
	require.True(t, result.Success, result.Error)
	require.NotNil(t, result.SourceLineage)
	require.NoError(t, result.SourceLineage.RequireComplete())
	require.Empty(t, result.SourceLineage.Sources)
}

// Before the adapter existed these tools were neither SourceLineageTool nor
// native ACL tools, so the registry refused them with
// ErrToolSourceLineageUnavailable even though the sandbox was authorized.
func TestExecuteToolWithSourceLineageAdmitsSkillFileTools(t *testing.T) {
	cases := []struct {
		name  string
		build func() (types.Tool, json.RawMessage)
	}{
		{
			name: "write_skill_file",
			build: func() (types.Tool, json.RawMessage) {
				return NewWriteSkillFileTool(&fakeSkillFileStore{}, testSkillDir),
					mustWriteSandboxArgs("SKILL.md", "# skill\n")
			},
		},
		{
			name: "edit_skill_file",
			build: func() (types.Tool, json.RawMessage) {
				store := &fakeSkillFileStore{existing: map[string][]byte{
					testSkillDir + "/SKILL.md": []byte("old line\n"),
				}}
				args, err := json.Marshal(map[string]any{
					"path":       "SKILL.md",
					"old_string": "old line",
					"new_string": "new line",
				})
				require.NoError(t, err)
				return NewEditSkillFileTool(store, testSkillDir), args
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tool, args := tc.build()
			registry := NewToolRegistry()
			registry.RegisterTool(tool)

			turn := types.NewWeKnoraACLSourceLineage(
				func(context.Context, *types.SourceLineage) error { return nil },
			)
			ctx := types.WithRAGSourceLineage(sandboxFileTestContext(), turn)

			result, err := registry.ExecuteToolWithSourceLineage(ctx, tool.Name(), args)
			require.NoError(t, err)
			require.NotNil(t, result)
			require.True(t, result.Success, result.Error)
			require.NotNil(t, result.SourceLineage)
			require.NoError(t, result.SourceLineage.RequireComplete())
		})
	}
}
