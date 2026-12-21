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
        parameters:
          - usermode_helper=disabled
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
needs its own image target:

No build is published, so push your own. Use a tag per commit: the manifests
pull `IfNotPresent`, and a reused tag leaves nodes on different builds.

```sh
tag=talos-$(git rev-parse --short HEAD)
docker buildx build -f Containerfile --target talos \
  --platform linux/amd64,linux/arm64 -t ghcr.io/<you>/r-drbd:$tag --push .
```

Set `newName` and `newTag` in `deploy/talos/kustomization.yaml` to match.

## Install

```sh
kubectl apply -k deploy/talos
```

Talos has no shell, so skip the `lvcreate` step in [install.md](install.md) and
let the agent build each Pool from blank disks (`spec.devices`).

## Known gap: host LVM and DRBD devices

Talos runs with `use_devicesfile = 0` and a read-only `/etc/lvm`, so the agent
warns `host LVM accepts DRBD devices`. If a volume holds its own LVM (a VM disk,
for example), the host may activate that guest volume group through
`/dev/drbdN`. Do not put LVM inside volumes on Talos.
