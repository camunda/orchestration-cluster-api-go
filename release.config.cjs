const base = require('@camunda8/sdk-infra/configs/release.config.base.cjs');

// Go modules are consumed straight from the git tag (pkg.go.dev indexes it), so
// there is no registry publish step: a release is the vX.Y.Z tag plus a GitHub
// Release. Tag-only (camunda/sdk-infra#157): semantic-release tags the commit the
// workflow tested and commits nothing. Release notes live in GitHub Releases, so
// CHANGELOG.md is no longer updated.
module.exports = base._helpers.tagOnly({
  ...base,
  plugins: [
    ...base._helpers.plugins({ changelog: false }),
    [
      '@semantic-release/exec',
      {
        verifyReleaseCmd: 'bash scripts/verify-release-major.sh "${nextRelease.version}"',
      },
    ],
    [
      '@semantic-release/github',
      {
        successComment: false,
      },
    ],
  ],
});
