"""为控制面故障注入提供 batch/v1 Job 的身份和终态条件。"""


def job_transport(transport):
    """保留原故障点。即使 POST 在服务端创建后丢失响应，GET 也能读取同一份元数据。"""
    jobs = {}

    def request(method, path, body):
        if method == "POST":
            name = body["metadata"]["name"]
            jobs[name] = {**body["metadata"], "uid": f"uid-{len(jobs) + 1}"}
        else:
            name = path.rsplit("/", 1)[-1]
        if method == "DELETE":
            assert body["preconditions"] == {"uid": jobs[name]["uid"]}
            assert body["propagationPolicy"] == "Foreground"
        code, response = transport(method, path, body)
        if method == "DELETE" or code not in (200, 201):
            return code, response
        job = dict(response, metadata=jobs[name])
        status = job.get("status", {})
        if status.get("succeeded") or status.get("failed"):
            outcome = "Complete" if status.get("succeeded") else "Failed"
            job["status"] = dict(status, conditions=[{"type": outcome, "status": "True"}])
        return code, job

    return request
