// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
// Count the list requests the runs page makes while it sits open (U43).
//
//   ARGO_UI_URL=... ARGO_NAMESPACE=... ARGO_EDITOR_TOKEN=... \
//     node test/scale/ui_run_list_requests.mjs [seconds] [hash]
import { launch, open, namespace } from "../../frontend/e2e/live.mjs";

const seconds = Number(process.argv[2] || 20),
  hash = process.argv[3] || "/runs";
const { browser, page } = await launch();
const counts = { argoWorkflowList: 0, kubernetesWorkflowList: 0, other: 0 };
let bytes = 0;
page.on("response", async (response) => {
  const url = new URL(response.url());
  if (
    url.pathname.includes(
      `/argo/api/v1/workflows/${encodeURIComponent(namespace)}`,
    )
  )
    counts.argoWorkflowList++;
  else if (url.pathname.includes("/kubernetes/apis/argoproj.io/v1alpha1/"))
    counts.kubernetesWorkflowList++;
  else if (
    url.pathname.includes("/argo/") ||
    url.pathname.includes("/kubernetes/")
  )
    counts.other++;
  else return;
  try {
    bytes += (await response.body()).length;
  } catch {
    /* navigation */
  }
});
const start = Date.now();
await open(page, hash);
await page
  .locator('table, [role="table"], .tableRow')
  .first()
  .waitFor({ timeout: 120000 });
const firstPaint = (Date.now() - start) / 1000;
await new Promise((resolve) => setTimeout(resolve, seconds * 1000));
await browser.close();
console.log(
  JSON.stringify({
    hash,
    seconds,
    first_rows_after_s: Number(firstPaint.toFixed(1)),
    ...counts,
    response_mib: Number((bytes / 2 ** 20).toFixed(1)),
  }),
);
