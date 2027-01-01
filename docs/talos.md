# Talos Linux

Tested on Talos v1.14.8 (arm64) with the `siderolabs/drbd` system extension.

## System extension

The node image needs `siderolabs/drbd`: add it to an
[Image Factory](https://factory.talos.dev) schematic and install or upgrade the
nodes with that installer image.

## Machine config

```yaml
machine:
  kernel:
    modules:
      - name: drbd
      - name: drbd_transport_tcp
      - name: dm_thin_pool
---
apiVersion: v1alpha1
kind: KubeletConfig
config:
  shutdownGracePeriod: 90s
  shutdownGracePeriodCriticalPods: 30s
```

## Image

Talos ships `lvm` and `xfsprogs` but not the other tools the agent calls, so it
needs its own image target, `--target talos` of the Containerfile.
CI publishes it for `linux/amd64` and `linux/arm64` to
`ghcr.io/erik142/r-drbd`:

- `talos-sha-<short commit>`: one build of main or of a release tag, never replaced.
- `talos-latest`: the newest main build.

## Install

```sh
kubectl apply -k deploy/talos
```

`deploy/talos` follows `talos-latest` and pulls on every start.
Nodes can then run different builds, and an agent restarted during a registry
outage stays down, so pin a build before the cluster holds data.

Talos has no shell, so skip the `lvcreate` step in [install.md](install.md) and
let the agent build each Pool from blank disks (`spec.devices`).

## Pin a build

Once the CI run of a commit on main has passed its `publish` job, take its tag:

```sh
git fetch origin
tag=talos-sha-$(git rev-parse origin/main | cut -c1-7)
docker buildx imagetools inspect "ghcr.io/erik142/r-drbd:$tag"
```

The inspect fails until the tag is published.
Then, in `deploy/talos/kustomization.yaml`, set `newTag` to that tag and remove
the two `imagePullPolicy` patches, which leaves the `IfNotPresent` of
`deploy/base`.
Apply again.
The CRDs and manifests come from your checkout, so check out the commit you pin.

## Your own build

To run a build that CI has not published, push your own under a tag per commit,
and set `newName` and `newTag` in `deploy/talos/kustomization.yaml` to match:

```sh
tag=talos-$(git rev-parse --short HEAD)
docker buildx build -f Containerfile --target talos \
  --platform linux/amd64,linux/arm64 -t ghcr.io/<you>/r-drbd:$tag --push .
```

## Known gap: host LVM and DRBD devices

Talos runs with `use_devicesfile = 0` and a read-only `/etc/lvm`, so the agent
warns `host LVM accepts DRBD devices`. If a volume holds its own LVM (a VM disk,
for example), the host may activate that guest volume group through
`/dev/drbdN`. Do not put LVM inside volumes on Talos.
