"""deploy.py - Publica la carpeta fabric/ en el workspace de PROD con fabric-cicd.

NO SE USA EN EL CI: PROD se publica con el deployment pipeline dp_maderanorte. Queda como alternativa
por código (por ejemplo, para publicar desde Azure DevOps sin deployment pipeline).

Variables de entorno: WORKSPACE_ID, AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, ENTORNO (PROD).
"""
import os

from azure.identity import ClientSecretCredential
from fabric_cicd import FabricWorkspace, publish_all_items

credencial = ClientSecretCredential(
    tenant_id=os.environ["AZURE_TENANT_ID"],
    client_id=os.environ["AZURE_CLIENT_ID"],
    client_secret=os.environ["AZURE_CLIENT_SECRET"],
)

ws = FabricWorkspace(
    workspace_id=os.environ["WORKSPACE_ID"],
    environment=os.environ.get("ENTORNO", "PROD"),  # clave en parameter.yml y value set de vl_madera
    repository_directory="fabric",
    item_type_in_scope=["VariableLibrary", "Lakehouse", "Notebook", "DataPipeline"],
    token_credential=credencial,
)

publish_all_items(ws)
# No se usa unpublish_all_orphan_items: borraría de PROD lo que no está en Git
# (por ejemplo, el informe de Power BI o el Data Agent creados a mano).
