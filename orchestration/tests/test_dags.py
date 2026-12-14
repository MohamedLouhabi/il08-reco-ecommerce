# -*- coding: utf-8 -*-
"""Tests des DAG (partie 4) : chargement sans erreur, tâches, ordre et planification.

    docker compose run --rm --no-deps airflow-scheduler python -m unittest discover -s /opt/airflow/tests -v
"""
import unittest

from airflow.models import DagBag


class TestDags(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)

    def test_aucune_erreur_import(self):
        self.assertEqual(self.dagbag.import_errors, {})

    def test_reco_quotidien(self):
        dag = self.dagbag.get_dag("reco_quotidien")
        self.assertIsNotNone(dag)
        self.assertEqual(dag.schedule_interval, "@daily")
        self.assertFalse(dag.catchup)
        ordre = ["controle_qualite", "tables_entree_ml", "produits_populaires", "entrainement_als",
                 "entrainement_fpgrowth", "export_dashboard", "evaluation", "rapport"]
        self.assertEqual(sorted(dag.task_ids), sorted(ordre))
        # chaque tâche dépend uniquement de la précédente : une chaîne sans branche ni cycle
        for avant, apres in zip(ordre, ordre[1:]):
            self.assertEqual(dag.get_task(apres).upstream_task_ids, {avant})
        self.assertEqual(dag.get_task("controle_qualite").upstream_task_ids, set())

    def test_maintenance_hudi(self):
        dag = self.dagbag.get_dag("maintenance_hudi")
        self.assertIsNotNone(dag)
        self.assertEqual(dag.schedule_interval, "0 3 * * 0")
        self.assertEqual(dag.task_ids, ["nettoyage_hudi"])


if __name__ == "__main__":
    unittest.main()
