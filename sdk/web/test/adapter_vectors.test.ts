import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { AdapterAuthError, computeDataLabelsSha256, computeDigestBinding, computeKeysetSha256, type JwksDocument } from "../src/index.js";

interface VectorsFile {
  keysets: Array<{ name: string; jwks: JwksDocument; keyset_sha256?: string; reject?: boolean }>;
  data_labels: Array<{ name: string; labels: string[]; sha256?: string; reject?: boolean }>;
  digest_bindings: Array<{
    name: string;
    requires_prepare: boolean;
    session_id: string;
    effect_id: string;
    capability_id: string;
    recipient: string;
    params_json_b64?: string;
    resource_version?: string;
    immutable_command_b64?: string;
    display_manifest_jcs_b64?: string;
    safety_projection: Record<string, unknown>;
    params_sha256?: string;
    projection_sha256?: string;
    reject?: boolean;
  }>;
}

const vectors = JSON.parse(readFileSync(new URL("../../../../testdata/adapter/vectors.json", import.meta.url), "utf8")) as VectorsFile;

test("Adapter golden vectors match Go and Python", async (t) => {
  for (const tc of vectors.keysets) {
    await t.test(`keyset/${tc.name}`, async () => {
      if (tc.reject) {
        await assert.rejects(computeKeysetSha256(tc.jwks), AdapterAuthError);
        return;
      }
      assert.equal(await computeKeysetSha256(tc.jwks), tc.keyset_sha256);
    });
  }

  for (const tc of vectors.data_labels) {
    await t.test(`data_labels/${tc.name}`, async () => {
      if (tc.reject) {
        await assert.rejects(computeDataLabelsSha256(tc.labels), AdapterAuthError);
        return;
      }
      assert.equal(await computeDataLabelsSha256(tc.labels), tc.sha256);
    });
  }

  for (const tc of vectors.digest_bindings) {
    await t.test(`digest_binding/${tc.name}`, async () => {
      const cmd: Record<string, unknown> = {
        sessionId: tc.session_id,
        recipient: tc.recipient,
      };
      if (tc.requires_prepare) {
        cmd.prepared = {
          resourceVersion: tc.resource_version,
          immutableCommand: tc.immutable_command_b64,
          displayManifestJcs: tc.display_manifest_jcs_b64,
          safetyProjection: tc.safety_projection,
        };
      } else {
        cmd.json = {
          paramsJson: tc.params_json_b64,
          safetyProjection: tc.safety_projection,
        };
      }
      const binding = {
        sessionId: tc.session_id,
        effectId: tc.effect_id,
        capabilityId: tc.capability_id,
        recipient: tc.recipient,
      };
      if (tc.reject) {
        await assert.rejects(computeDigestBinding(cmd, tc.requires_prepare, binding), AdapterAuthError);
        return;
      }
      const got = await computeDigestBinding(cmd, tc.requires_prepare, binding);
      assert.equal(got.paramsSha256, tc.params_sha256);
      assert.equal(got.projectionSha256, tc.projection_sha256);
    });
  }
});
