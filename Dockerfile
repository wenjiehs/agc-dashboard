FROM scratch
COPY dist/agc-dashboard-linux /agc-dashboard
USER 65532:65532
EXPOSE 7842
ENTRYPOINT ["/agc-dashboard"]
