# Pins for the VM lanes, never built: the builder of the VM disk and the
# MicroShift image the disk is made from. Dependabot bumps them, and the
# bump PR runs the VM lanes on the new disk.
FROM quay.io/centos-bootc/bootc-image-builder:latest@sha256:02251daf6d6f8432bed6c46b4bce14ffefc3880bbdd3265cc8f17134a450ad3f AS bib
FROM ghcr.io/epheo/microshift:latest@sha256:ad9daad065def9af0dd27286723027f0fa247d415e3efe6859ec143588804a1a
