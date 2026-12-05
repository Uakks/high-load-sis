from pathlib import Path
import unittest

import yaml


class ManifestTests(unittest.TestCase):
    def test_kubernetes_hpa_and_dependencies(self):
        objects = []
        for path in Path("k8s").glob("*.yaml"):
            objects.extend(yaml.safe_load_all(path.read_text()))
        hpa = next(o for o in objects if o["kind"] == "HorizontalPodAutoscaler")
        self.assertEqual(hpa["apiVersion"], "autoscaling/v2")
        self.assertEqual(hpa["spec"]["scaleTargetRef"]["name"], "leaderboard-api")
        self.assertGreaterEqual(hpa["spec"]["maxReplicas"], 3)
        workloads = {
            o["metadata"]["name"]: o["spec"] for o in objects
            if o["kind"] in ("Deployment", "StatefulSet")
        }
        expected = {
            "leaderboard-api", "leaderboard-outbox-relay", "leaderboard-rank-worker",
            "postgres", "redis", "kafka",
        }
        self.assertTrue(expected <= workloads.keys())
        api = workloads["leaderboard-api"]
        self.assertNotIn("replicas", api)
        for container in api["template"]["spec"]["containers"]:
            self.assertIn("cpu", container["resources"]["requests"])

    def test_docker_compose_services(self):
        data = yaml.safe_load(Path("docker-compose.yml").read_text())
        self.assertTrue({"primary", "replica", "pgbouncer", "redis", "kafka", "api", "outbox-relay", "rank-worker"} <= set(data["services"]))


if __name__ == "__main__":
    unittest.main()
