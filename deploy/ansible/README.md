# Metrics-only Linux hosts

Use this playbook on fresh amd64 Ubuntu hosts. It owns the agent configuration
and credential, disables log forwarding and labels each point with `host_name`.
The inventory group is `metrics_hosts`. Use each machine's short hostname as
its inventory name and configure SSH access through your local SSH config.
The remote user needs sudo.

Set `ANSIBLE_INVENTORY` to your private inventory path and `AGENT_FILES` to a
private directory outside the checkout. Put the v0.3.4 amd64 Debian package
and one file named `<hostname>.key` per host there. Each file must contain only
a project ingest key with `obs.metrics.ingest`. Keep the directory mode 0700
and key files mode 0600. The role verifies the package against its pinned digest.

```sh
ansible-playbook --syntax-check deploy/ansible/metrics.yml
ansible-playbook deploy/ansible/metrics.yml
```

Keep the same destination project on subsequent runs. For project migrations,
follow the queue and target guidance in the repository README first.
