"""Core PandaHub class for managing pandapower/pandapipes networks and timeseries in MongoDB."""

import builtins
import contextlib
import json
import logging
import time
import warnings
from collections.abc import Callable, Iterable, Sequence
from functools import partial, reduce, wraps
from inspect import _empty, signature
from itertools import chain
from operator import getitem
from types import NoneType
from typing import Any, ClassVar, Optional, TypeAlias
from uuid import UUID

import numpy as np
import pandapipes as pps
import pandapower as pp
import pandapower.io_utils as io_pp
import pandas as pd
import pymongoarrow.monkey
from bson.errors import InvalidId
from bson.objectid import ObjectId
from packaging import version
from pandapipes import FromSerializableRegistryPpipe
from pandapipes import from_json_string as from_json_pps
from pymongo import MongoClient, ReplaceOne, ReturnDocument
from pymongo.collection import Collection
from pymongo.database import Database
from pymongo.errors import ConnectionFailure, DuplicateKeyError

from pandahub import __version__
from pandahub.lib import get_mongo_client
from pandahub.lib.database_toolbox import (
    convert_element_to_dict,
    convert_geojsons,
    convert_timeseries_to_subdocuments,
    create_timeseries_document,
    decompress_timeseries_data,
    get_dtypes,
    get_metadata_for_timeseries_collections,
    json_to_object,
    serialize_object_data,
)
from pandahub.lib.datatypes import DATATYPES
from pandahub.lib.load_spec import Columns, LoadSpec, include, resolve_projection
from pandahub.lib.mongodb_indexes import MONGODB_INDEXES
from pandahub.lib.settings import pandahub_settings as ph_settings
from pandahub.lib.topology import (
    POWER_TOPOLOGY,
    ComponentClass,
    SwitchSchema,
    TopologySchema,
    merge_components,
    pipe_topology,
    public_pipe_components,
    set_component_list,
    stored_components_in_use,
)

logger = logging.getLogger(__name__)
pymongoarrow.monkey.patch_all()

# -------------------------
# Typing
# -------------------------

ProjectID: TypeAlias = str | int | ObjectId
SettingsValue: TypeAlias = str | int | float | list | dict
PandaNet: TypeAlias = pp.pandapowerNet | pps.pandapipesNet
PandaPowerNet: TypeAlias = pp.pandapowerNet
PandaPipesNet: TypeAlias = pps.pandapipesNet

# -------------------------
# Exceptions
# -------------------------


class PandaHubError(Exception):
    """Exception raised for PandaHub-specific errors, carrying an HTTP-style status code."""

    def __init__(self, message: str, status_code: int = 400) -> None:
        self.status_code = status_code
        super().__init__(message)


# -------------------------
# PandaHub
# -------------------------


def validate_variant_type(variant: int | None) -> None:
    """Raise a ValueError if variant is not int | None."""
    if not isinstance(variant, (int, NoneType)):
        msg = f"variant must be int or None, but got {variant} of type {type(variant)}"
        raise ValueError(msg)


def re_arg(kwarg_map: dict[str, str]) -> Callable:
    """Return a decorator that renames deprecated keyword arguments to their new names."""
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            new_kwargs = {}
            for k, v in kwargs.items():
                if k in kwarg_map:
                    warnings.warn(
                        f"{func.__name__}(): keyword argument '{k}' is deprecated, use '{kwarg_map[k]}' instead",
                        DeprecationWarning,
                        stacklevel=2,
                    )
                new_kwargs[kwarg_map.get(k, k)] = v
            return func(*args, **new_kwargs)

        return wrapped

    return decorator


class PandaHub:
    """Main interface for storing and retrieving pandapower/pandapipes networks and timeseries in MongoDB."""

    permissions: ClassVar[dict[str, frozenset[str]]] = {
        "read": frozenset({"owner", "developer", "guest"}),
        "write": frozenset({"owner", "developer"}),
        "user_management": frozenset({"owner"}),
        "delete_project": frozenset({"owner"}),
    }

    # -------------------------
    # Initialization
    # -------------------------

    def __init__(
        self,
        connection_url: str = ph_settings.mongodb_url,
        connection_user: str = ph_settings.mongodb_user,
        connection_password: str = ph_settings.mongodb_password,
        check_server_available: bool = False,
        user_id: str | None = None,
        datatypes: dict = DATATYPES,
        mongodb_indexes: dict = MONGODB_INDEXES,
        elements_without_vars: list | tuple | None = None,
        create_indexes_with_project: bool = ph_settings.create_indexes_with_project,
    ) -> None:
        self._datatypes = datatypes
        self.mongodb_indexes = mongodb_indexes
        self.mongo_client = get_mongo_client(
            connection_url=connection_url,
            connection_user=connection_user,
            connection_password=connection_password,
        )
        self._elements_without_vars = ["variant"] if elements_without_vars is None else elements_without_vars
        self.create_indexes_with_project = create_indexes_with_project

        self.mongo_client_global_db = None
        self.active_project = None
        self.user_id = user_id
        self.base_variant_filter = {
            "$or": [
                {"var_type": "base"},
                {"var_type": None},
                {"var_type": np.nan},
            ]
        }
        if check_server_available:
            self.server_is_available()

    @property
    def project_db(self) -> Database:
        """Get the database of the current active project."""
        return self.get_project_database()

    @property
    def mgmt_db(self) -> Database:
        """Get the user_management database."""
        return self.mongo_client["user_management"]

    @property
    def users_collection(self) -> Collection:
        """Get the users collection."""
        return self.mongo_client["user_management"]["users"]

    @property
    def projects_collection(self) -> Collection:
        """Get the projects collection."""
        return self.mongo_client["user_management"]["projects"]

    @property
    def active_project_id(self) -> str | None:
        """Get the active project id as string."""
        return None if self.active_project is None else str(self.active_project["_id"])

    # -------------------------
    # Database connection checks
    # -------------------------

    def server_is_available(self) -> bool:
        """Check if the MongoDB server is available."""
        try:
            self.mongo_client.admin.command("ping")
            return True
        except ConnectionFailure as e:
            logger.exception(e)
            return False

    def close(self, force: bool = False) -> None:
        """Close the database connection."""
        if ph_settings.pandahub_global_db_client and not force:
            msg = "Closing the global MongoClient instance will break all subsequent database connections. If this is intentional, use force=True"
            raise PandaHubError(msg)
        self.mongo_client.close()

    # -------------------------
    # Permission check
    # -------------------------

    def check_permission(self, permission: str) -> None:
        """Raise PandaHubError if the active user lacks the given permission."""
        if self.active_project is None:
            msg = "No project is activated"
            raise PandaHubError(msg)
        if not self.has_permission(permission):
            msg = f"You don't have {permission} rights on this project"
            raise PandaHubError(msg, 403)

    def has_permission(self, permission: str) -> bool:
        """Return True if the active user has the given permission."""
        if "users" not in self.active_project:
            return True

        user = self._get_user()

        if user is None:
            return False

        if user["is_superuser"]:
            return True

        users = self.active_project["users"]
        if self.user_id not in users:
            return False
        role = users[self.user_id]
        return role in self.permissions[permission]

    def get_permissions_by_role(self, role: str) -> list[str]:
        """Return the list of permission names granted to the given role."""
        permissions = []
        for perm, roles in self.permissions.items():
            if role in roles:
                permissions.append(perm)
        return permissions

    # -------------------------
    # User handling
    # -------------------------

    def get_user_by_email(self, email: str) -> dict | None:
        """Return the user document for the given email, or None if not found."""
        user_mgmnt_db = self.mongo_client["user_management"]
        user = user_mgmnt_db["users"].find_one({"email": email}, collation={"locale": "en", "strength": 2})
        if user is None:
            return None
        if str(user["_id"]) != self.user_id:
            self.check_permission("user_management")
        return user

    def _get_user(self) -> dict | None:
        user_mgmnt_db = self.mongo_client["user_management"]
        return user_mgmnt_db["users"].find_one({"_id": UUID(self.user_id)}, projection={"hashed_password": 0})

    # -------------------------
    # Project handling
    # -------------------------

    def create_project(
        self,
        name: str,
        settings: dict | None = None,
        realm: str | None = None,
        metadata: dict | None = None,
        project_id: ProjectID | None = None,
        activate: bool = True,
        additional_project_data: dict | None = None,
    ) -> dict:
        """Create a new project in the database and optionally activate it."""
        if self.project_exists(name, realm):
            msg = "Project already exists"
            raise PandaHubError(msg)
        if settings is None:
            settings = {}
        if metadata is None:
            metadata = {}
        if additional_project_data is None:
            additional_project_data = {}
        project_data = {
            "name": name,
            "realm": realm,
            "settings": settings,
            "metadata": metadata,
            "version": __version__,
            **additional_project_data,
        }
        if project_id:
            project_data["_id"] = project_id
        if self.user_id is not None:
            project_data["users"] = {self.user_id: "owner"}
        self.mongo_client["user_management"]["projects"].insert_one(project_data)
        if self.create_indexes_with_project:
            self._create_mongodb_indexes(project_data["_id"])
        if activate:
            self.set_active_project_by_id(project_data["_id"])
        return project_data

    def delete_project(self, i_know_this_action_is_final: bool = False, project_id: ProjectID | None = None) -> None:
        """Delete a project, checking the required permission."""
        if project_id is not None:
            self.set_active_project_by_id(project_id)
        project_id = self.active_project["_id"]
        self.check_permission("delete_project")
        if not i_know_this_action_is_final:
            msg = "Calling this function will delete the whole project and all the nets stored within. It can not be reversed. Add 'i_know_this_action_is_final=True' to confirm."
            raise PandaHubError(msg)
        self._delete_project(project_id)

    def _delete_project(self, project_id: ProjectID) -> None:
        """Delete project by id."""
        self.mongo_client.drop_database(str(project_id))
        self.mongo_client.user_management.projects.delete_one({"_id": project_id})
        self.active_project = None

    def get_projects(
        self, query_filter: dict | None = None, projection: dict | list | None = None, realm: str | None = None
    ) -> list[dict]:
        """Return a list of projects the active user has access to.

        If the active user is superuser, project documents for all users will be returned. The project documents additionally
        contain a field "permission" with the user's permission value, and "_id" is mapped to "id" and cast to string.

        If no user is active, only projects not under user management will be returned.

        Parameters
        ----------
        query_filter:
            Return only projects matching the given filter. User management / realm filtering is always applied additionally.
        projection:
            mongodb query projection to filter fields on the returned project documents.
        realm:
            Return only projects with matching realm.

        Returns
        -------
        list[dict]
            A list of project documents the user has access to.
        """
        projection = {} if projection is None else projection
        query_filter = {} if query_filter is None else query_filter
        if self.user_id is not None:
            user = self._get_user()
            if not user["is_superuser"]:
                query_filter |= {f"users.{self.user_id}": {"$exists": True}}
        else:
            query_filter |= {"users": {"$exists": False}}
        if realm is not None:
            query_filter["realm"] = realm
        projects = self.projects_collection.find(query_filter, projection).to_list()
        for project in projects:
            if "_id" in project:
                project["id"] = str(project.pop("_id"))
            if self.user_id and "users" in project:
                role = project["users"].get(self.user_id)
                project["permissions"] = self.get_permissions_by_role(role)
            else:
                project["permissions"] = None
        return projects

    def get_project_names(self) -> list[str]:
        """Return a list with names the current user has access to."""
        return [project["name"] for project in self.get_projects(projection={"_id": 0, "name": 1})]

    def set_active_project(self, project_name: str, realm: str | None = None, ignore_user_lock: bool | None = False) -> None:
        """Set the active project by name, optionally filtered by realm."""
        projects = self.get_projects(query_filter={"name": project_name}, realm=realm, projection=["_id"])
        if len(projects) == 0:
            msg = "Project not found!"
            raise PandaHubError(msg, 404)
        if len(projects) > 1:
            msg = "Multiple projects found!"
            raise PandaHubError(msg)
        project_id = projects[0]["id"]
        self.set_active_project_by_id(project_id, ignore_user_lock=ignore_user_lock)

    def set_active_project_by_id(self, project_id: ProjectID, ignore_user_lock: bool | None = False) -> None:
        """Set the active project by its id."""
        with contextlib.suppress(InvalidId):
            project_id = ObjectId(project_id)
        self.active_project = self._get_project_document({"_id": project_id}, ignore_user_lock=ignore_user_lock)
        if self.active_project is None:
            msg = "Project not found!"
            raise PandaHubError(msg, 404)

    def rename_project(self, project_name: str) -> None:
        """Rename the active project, raising an error if the new name is already taken."""
        self.has_permission("write")
        project_collection = self.mongo_client["user_management"].projects
        realm = self.active_project["realm"]
        if self.project_exists(project_name, realm):
            msg = "Can't rename - project with this name already exists"
            raise PandaHubError(msg)
        project_collection.update_one({"_id": self.active_project["_id"]}, {"$set": {"name": project_name}})
        self.set_active_project(project_name, realm)

    def change_realm(self, realm: str | None) -> None:
        """Change the realm of the active project, raising an error if the name/realm pair already exists."""
        self.has_permission("write")
        project_collection = self.mongo_client["user_management"].projects
        project_name = self.active_project["name"]
        if self.project_exists(project_name, realm):
            msg = "Can't change realm - project with this name already exists"
            raise PandaHubError(msg)
        project_collection.update_one({"_id": self.active_project["_id"]}, {"$set": {"realm": realm}})
        self.set_active_project(project_name, realm)

    def lock_project(self) -> bool:
        """Lock active project with the current user.

        Returns True if the project was successfully locked for current active user, and False if another user already held a lock on the project.
        """
        result = self.projects_collection.find_one_and_update(
            {"_id": self.active_project["_id"], "locked_by": {"$in": [self.user_id, None]}},
            {"$set": {"locked_by": self.user_id}},
        )
        return result is not None

    def unlock_project(self) -> bool:
        """Unlock active project with the current user.

        Returns True if the project was successfully unlocked with the current user, and False if the project lock is held by another user.
        """
        result = self.projects_collection.find_one_and_update(
            {"_id": self.active_project["_id"], "locked_by": {"$in": [self.user_id, None]}},
            {"$set": {"locked_by": None}},
        )
        return result is not None

    def force_unlock_project(self, project_id) -> None:
        """Clear the lock on a project (owner or superuser access required)."""
        project = self.projects_collection.find_one({"_id": ObjectId(project_id)})
        user = self._get_user()
        if project is None:
            return None
        if "users" not in project or self.user_id in project["users"] or user["is_superuser"]:
            return self.projects_collection.update_one(
                {"_id": ObjectId(project_id)},
                {"$set": {"locked_by": None}},
            )
        msg = "You don't have rights to access this project"
        raise PandaHubError(msg, 403)

    def project_exists(self, project_name: str | None = None, realm: str | None = None) -> bool:
        """Return True if a project with the given name and realm exists."""
        project = self.projects_collection.find_one({"name": project_name, "realm": realm})
        return project is not None

    def _get_project_document(self, filter_dict: dict, ignore_user_lock: bool | None = False) -> dict | None:
        projects = self.projects_collection.find(filter_dict).to_list()
        if len(projects) == 0:  # project doesn't exist
            return None
        if len(projects) > 1:
            msg = "Duplicate Project detected. This should never happen if you create projects through the API. Remove duplicate projects manually in the database."
            raise PandaHubError(msg)
        project_doc = projects[0]
        if "users" not in project_doc:
            return project_doc  # project is not user protected

        user = self._get_user()
        if not user["is_superuser"] and self.user_id not in project_doc["users"]:
            msg = "You don't have rights to access this project"
            raise PandaHubError(msg, 403)
        if not ignore_user_lock:
            locked_by = project_doc.get("locked_by")
            if locked_by is not None and locked_by != self.user_id:
                msg = "Project is locked by another user"
                raise PandaHubError(msg)
        return project_doc

    def _get_project_database(self) -> Database:
        return self.get_project_database()

    def get_project_database(self, collection: str | None = None) -> Database:
        """
        Get the database for the current active project.

        Parameters
        ----------
        collection or None
            Name of document collection (DEPRECATED)

        Returns
        -------
        pymongo.database.Database
        """
        if self.active_project is None:
            msg = "Can not access project database - no project active!"
            raise PandaHubError(msg)
        project_id = str(self.active_project["_id"])
        if collection is None:
            return self.mongo_client[project_id]
        logger.warning(
            "Passing a collection to get_project_database is deprecated. Use get_project_collection instead!"
        )
        return self.get_project_collection(collection)

    def get_project_collection(self, collection_name: str, *, from_element_name: bool=False) -> Collection:
        """
        Get a MongoClient instance connected to the database for the current active project, optionally set to the given collection.

        Parameters
        ----------
        collection_name
            Name of document collection
        from_element_name
            Convert the element name to collection name (adds net_ prefix if necessary)

        Returns
        -------
        pymongo.collection.Collection
        """
        if from_element_name:
            collection_name = self._collection_name_of_element(collection_name)
        return self.get_project_database()[collection_name]

    def _get_global_database(self) -> Database:
        if self.mongo_client_global_db is None and ph_settings.mongodb_global_database_url is not None:
            mongo_client_args = {
                "host": ph_settings.mongodb_global_database_url,
                "uuidRepresentation": "standard",
            }
            if ph_settings.mongodb_global_database_user:
                mongo_client_args |= {
                    "username": ph_settings.mongodb_global_database_user,
                    "password": ph_settings.mongodb_global_database_password,
                }
            self.mongo_client_global_db = MongoClient(**mongo_client_args)
        if self.mongo_client_global_db is None:
            return self.mongo_client["global_data"]
        return self.mongo_client_global_db["global_data"]

    def get_network_ids(self) -> list[int]:
        """
        Retrieve the id's of all networks in the active project.

        Returns
        -------
        list
            network ids
        """
        return self.get_project_collection("_networks").find({}, {"_id:": 1}).distinct("_id")

    def get_project_version(self) -> str:
        """Return the schema version string of the active project."""
        return self.active_project.get("version", "0.2.2")

    def upgrade_project_to_latest_version(self) -> None:
        """Upgrade the active project's data schema to the current pandahub version."""
        # TODO: check that user has right to write user_management
        # TODO: these operations should be encapsulated in a transaction in order to avoid
        #      inconsistent Database states in case of occuring errors

        if self.active_project["version"] == __version__:
            return

        if version.parse(self.get_project_version()) < version.parse("0.2.3"):
            db = self.project_db
            all_collection_names = db.list_collection_names()
            old_net_collections = [
                name
                for name in all_collection_names
                if not name.startswith("_") and name != "timeseries" and not name.startswith("net_")
            ]

            for element in old_net_collections:
                db[element].rename(self._collection_name_of_element(element))
            # for all networks
            for d in db["_networks"].find({}, projection={"sector": 1, "data": 1}).to_list():
                # load old format
                if d.get("sector", "power") == "power":
                    data = {k: json.loads(v, cls=io_pp.PPJSONDecoder) for k, v in d["data"].items()}
                else:
                    data = {k: from_json_pps(v) for k, v in d["data"].items()}
                # save new format
                for key, dat in data.items():
                    try:
                        json.dumps(dat)
                        serialized = dat
                    except Exception:
                        serialized = f"serialized_{json.dumps(data, cls=io_pp.PPJSONEncoder)}"
                    data[key] = serialized
                db["_networks"].update_one({"_id": d["_id"]}, {"$set": {"data": data}})

            logger.info(
                f"upgraded projekt '{self.active_project['name']}' from version {self.get_project_version()} to version 0.2.3"
            )

        project_collection = self.mongo_client["user_management"].projects
        project_collection.update_one({"_id": self.active_project["_id"]}, {"$set": {"version": __version__}})
        self.active_project["version"] = __version__

    # -------------------------
    # Project settings and metadata
    # -------------------------

    def get_project_settings(self, project_id: ProjectID | None = None) -> dict:
        """Return the settings dict of the active project."""
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("read")
        return self.active_project["settings"]

    def get_project_setting_value(self, setting: str, project_id: ProjectID | None = None):
        """
        Retrieve the value of a setting.

        Parameters
        ----------
        setting: str
            The setting to retrieve - use dot notation to index into nested settings.
        project_id: str or None
            The project id to retrieve the setting from. Applies to the current active project if None.

        Returns
        -------
        Settings value or None
            The settings' value if set in the database or None if the setting is not defined.
        """
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("read")
        _id = self.active_project["_id"]
        project_collection = self.mongo_client["user_management"]["projects"]
        setting_string = f"settings.{setting}"
        setting = project_collection.find_one({"_id": _id}, {"_id": 0, setting_string: 1})
        try:
            return reduce(getitem, setting_string.split("."), setting)
        except KeyError:
            return None

    def set_project_settings(self, settings: dict, project_id: ProjectID | None = None) -> None:
        """Merge the given settings dict into the active project's settings."""
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")
        _id = self.active_project["_id"]
        new_settings = {**self.active_project["settings"], **settings}
        project_collection = self.mongo_client["user_management"]["projects"]
        project_collection.update_one({"_id": _id}, {"$set": {"settings": new_settings}})
        self.active_project["settings"] = new_settings

    def set_project_settings_value(self, parameter: str, value: SettingsValue, project_id: ProjectID | None = None) -> None:
        """Set a single project setting by dot-notation parameter name."""
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")
        _id = self.active_project["_id"]
        project_collection = self.mongo_client["user_management"]["projects"]
        setting_string = f"settings.{parameter}"
        project_collection.update_one({"_id": _id}, {"$set": {setting_string: value}})
        self.active_project["settings"][parameter] = value

    def get_project_metadata(self, project_id: ProjectID | None = None) -> dict:
        """Return the metadata dict of the active project."""
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("read")
        metadata = self.active_project.get("metadata") or {}

        # Workaround until mongo 5.0
        def restore_empty(data: dict) -> None:
            for key, val in data.items():
                new_val = val
                if isinstance(val, dict):
                    restore_empty(val)
                elif isinstance(val, str):
                    if val == "_none":
                        new_val = None
                    elif val.startswith("_empty_"):
                        t = getattr(builtins, val.replace("_empty_", ""))
                        new_val = t()
                data[key] = new_val

        restore_empty(metadata)
        return metadata

    def set_project_metadata(self, metadata: dict, project_id: ProjectID | None = None) -> None:
        """Merge the given metadata dict into the active project's metadata."""
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")
        project_data = self.active_project
        new_metadata = {**project_data["metadata"], **metadata} if "metadata" in project_data else metadata

        # Workaround until mongo 5.0
        def replace_empty(updated: dict, data: dict) -> None:
            for key, val in data.items():
                if val is None:
                    updated[key] = "_none"
                elif hasattr(val, "__iter__") and len(val) == 0:
                    updated[key] = f"_empty_{type(val).__name__}"
                elif isinstance(val, dict):
                    sub_upd = {}
                    replace_empty(sub_upd, val)
                    updated[key] = sub_upd
                else:
                    updated[key] = val

        update_metadata = {}
        replace_empty(update_metadata, new_metadata)

        self.mongo_client.user_management.projects.update_one(
            {"_id": project_data["_id"]},
            [
                {"$unset": "metadata"},  # deletion needed because set won't delete not existing fields
                {"$set": {"metadata": update_metadata}},
            ],
        )
        self.active_project["metadata"] = update_metadata

    # -------------------------
    # Project user management
    # -------------------------

    def get_project_users(self) -> list[dict]:
        """Return a list of users in the active project with their emails and roles."""
        self.check_permission("user_management")
        project_users = self.active_project["users"]
        users = self.mongo_client["user_management"]["users"].find(
            {"_id": {"$in": [UUID(user_id) for user_id in project_users]}}
        )
        return [{"email": user["email"], "role": project_users[str(user["_id"])]} for user in users]

    def add_user_to_project(self, email: str, role: str) -> dict | None:
        """Add a user by email to the active project with the given role."""
        self.check_permission("user_management")
        user = self.get_user_by_email(email)
        if user is None:
            return None
        user_id = user["_id"]
        self.mongo_client["user_management"]["projects"].update_one(
            {"_id": self.active_project["_id"]}, {"$set": {f"users.{user_id}": role}}
        )
        return user

    def change_project_user_role(self, email: str, new_role: str) -> None:
        """Change the role of a project member identified by email."""
        self.check_permission("user_management")
        user = self.get_user_by_email(email)
        if user is None:
            return
        user_id = user["_id"]
        self.mongo_client["user_management"]["projects"].update_one(
            {"_id": self.active_project["_id"]},
            {"$set": {f"users.{user_id}": new_role}},
        )

    def remove_user_from_project(self, email: str) -> None:
        """
        Remove a user from the active project.

        Users can always remove themselves from a project, regardless of their project role. Removing other users from the currently active
        project requires the "user_management" role.

        The project will be deleted if it had no other members.

        Parameters
        ----------
        email: str
            The email adress of the user to remove from project.

        Returns
        -------
        None
        """
        user = self.get_user_by_email(email)
        if user is None:
            return
        user_id = user["_id"]
        # check permission only if the user tries to remove a different user to
        # allow leaving a project with just 'read' permission
        removing_own_user = str(user_id) == self.user_id
        if not removing_own_user:
            self.check_permission("user_management")
        self._remove_user_from_project(user_id, self.active_project["_id"])
        if removing_own_user:
            self.active_project = None
        return

    def _remove_user_from_project(self, user_id: UUID | str, project_id: ProjectID) -> None:
        """Remove the user id from the project document and delete project if it has no other users.."""
        project = self.projects_collection.find_one_and_update(
            {"_id": project_id}, {"$unset": {f"users.{user_id}": ""}}, ["users"], return_document=ReturnDocument.AFTER
        )
        if len(project["users"]) == 0:
            self._delete_project(project_id)

    # -------------------------
    # Net handling
    # -------------------------

    def get_all_nets_metadata_from_db(self, project_id: ProjectID | None = None) -> list[dict]:
        """Return metadata documents for all networks in the active project."""
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("read")
        db = self._get_project_database()
        return db["_networks"].find().to_list()

    def get_network_by_name(
        self, name: str, *args: object, project_id: ProjectID | None = None, **kwargs: object
    ) -> PandaNet | None:
        """Load a network by name from the active project database.

        Parameters
        ----------
        name : str
            Name of the network. Raises a ``PandaHubError`` if several networks have it.
        *args : object
            Deprecated: the options in their old positional order (``include_results``,
            ``only_tables``, ``project_id``, ``geo_mode``, ``variant``, ``convert``).
            Pass them as keyword arguments.
        project_id : ProjectID | None, optional
            Project to activate first; the active project if None.
        **kwargs : object
            Passed on to ``get_network``.

        Returns
        -------
        PandaNet | None
            The network, or None if no network has the name.
        """
        kwargs |= _positional_options(
            "get_network_by_name",
            ("include_results", "only_tables", "project_id", "geo_mode", "variant", "convert"),
            args,
        )
        project_id = kwargs.pop("project_id", project_id)
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("read")
        net_id = self._get_net_id_from_name(name, self._get_project_database())
        if net_id is None:
            return None
        return self.get_network(net_id, **kwargs)

    def get_network(
        self,
        net_id,
        include_results: bool = True,
        only_tables=None,
        convert: bool = True,
        geo_mode: str = "string",
        variant=None,
        *,
        load_spec: LoadSpec | None = None,
    ) -> PandaNet:
        """Load a network by id from the active project database.

        Parameters
        ----------
        load_spec : LoadSpec | None, optional
            Tables and columns to load. Replaces ``include_results`` and
            ``only_tables``, which can't be combined with it. None loads what
            ``include_results`` / ``only_tables`` select.

        Raises
        ------
        ValueError
            If ``load_spec`` is combined with ``include_results=False`` or
            ``only_tables``.
        """
        self.check_permission("read")
        _check_load_spec_options(load_spec, include_results, only_tables)
        return self._get_net_from_db_by_id(
            net_id,
            include_results,
            only_tables,
            convert=convert,
            geo_mode=geo_mode,
            variant=variant,
            # only if given: subclasses may override this method without load_spec
            **({"load_spec": load_spec} if load_spec is not None else {}),
        )

    def _get_net_from_db_by_id(
        self,
        net_id,
        include_results: bool = True,
        only_tables=None,
        convert: bool = True,
        geo_mode: str = "string",
        variant=None,
        *,
        load_spec: LoadSpec | None = None,
    ) -> PandaNet:
        _check_load_spec_options(load_spec, include_results, only_tables)
        if load_spec is None:
            load_spec = LoadSpec.from_options(include_results, only_tables)
        db = self._get_project_database()
        meta = self._get_network_metadata(db, net_id)
        topology = self._net_topology(meta)
        # the node columns (and the type of switches), as get_subnet loads them;
        # column needs only: the tables follow the spec literally
        load_spec = load_spec.require(_topology_needs(topology))

        package = pp if meta.get("sector", "power") == "power" else pps
        net = package.create_empty_network()

        # add all elements that are stored as dataframes
        collection_names = self.get_net_collections(db)
        for collection_name in collection_names:
            el = self._element_name_of_collection(collection_name)
            if not load_spec.loads_table(el):
                continue
            projection = resolve_projection(load_spec, el)
            # via the overridable loader; columns / exclude_columns only if set, so
            # subclasses overriding it without them keep working
            projection_args = {}
            if isinstance(projection, list):
                projection_args["columns"] = projection
            elif projection:
                projection_args["exclude_columns"] = list(projection)
            self._add_element_from_collection(
                net,
                db,
                el,
                net_id,
                geo_mode=geo_mode,
                variant=variant,
                # read once above; otherwise every table re-reads the metadata
                dtypes=meta.get("dtypes"),
                **projection_args,
            )
        # add data that is not stored in dataframes
        self.deserialize_and_update_data(net, meta)
        self._set_component_list(net, meta)

        if convert:
            package.convert_format(net)

        return net

    def deserialize_and_update_data(self, net, meta) -> None:
        """Deserialize non-DataFrame network data from the metadata document and update the network."""
        registry = (
            io_pp.FromSerializableRegistry if meta.get("sector", "power") == "power" else FromSerializableRegistryPpipe
        )
        if version.parse(self.get_project_version()) <= version.parse("0.2.3"):
            data = {
                k: json.loads(v, cls=io_pp.PPJSONDecoder, registry_class=registry) for k, v in meta["data"].items()
            }
            net.update(data)
        else:
            for key, value in meta["data"].items():
                new_value = value
                if isinstance(value, str) and value.startswith("serialized_"):
                    new_value = json.loads(value[11:], cls=io_pp.PPJSONDecoder, registry_class=registry)
                net[key] = new_value

    def get_subnet_by_name(self, name: str, *args: object, **kwargs: object) -> PandaNet | (tuple[PandaNet, list] | None):
        """Load a subnetwork by name from the active project database.

        Parameters
        ----------
        name : str
            Name of the network. Raises a ``PandaHubError`` if several networks have it.
        *args : object
            Deprecated: the options in their old positional order (``node_filter``,
            ``include_results``, ``add_edge_branches``, ``geo_mode``, ``variant``,
            ``additional_filters``). Pass them as keyword arguments.
        **kwargs : object
            Passed on to ``get_subnet``.

        Returns
        -------
        PandaNet | tuple[PandaNet, list] | None
            The subnetwork (see ``get_subnet``), or None if no network has the name.
        """
        kwargs |= _positional_options(
            "get_subnet_by_name",
            ("node_filter", "include_results", "add_edge_branches", "geo_mode", "variant", "additional_filters"),
            args,
        )
        self.check_permission("read")
        net_id = self._get_net_id_from_name(name, self._get_project_database())
        if net_id is None:
            return None
        return self.get_subnet(net_id, **kwargs)

    @re_arg({"bus_filter": "node_filter"})
    def get_subnet(
        self,
        net_id,
        node_filter=None,
        line_filter=None,
        include_results: bool = True,
        add_edge_branches=True,
        geo_mode="string",
        variant=None,
        ignore_elements=(),
        additional_filters: dict[str, Callable[[PandaNet], dict]] | None = None,
        additional_edge_filters: dict[
            str, tuple[list[str] | tuple[str, ...] | None, bool, dict | None, Callable[[PandaNet], dict] | None]
        ]
        | None = None,
        *,
        return_edge_branch_nodes: bool = False,
        load_spec: LoadSpec | None = None,
    ) -> PandaNet | (tuple[PandaNet, list]):
        """Load a filtered subnetwork by id from the active project database.

        Starting from the nodes selected by ``node_filter``, loads the branches
        connected to them, the nodes on the other side of these branches, the
        switches, the node elements and all other tables (rows of tables sharing an
        index with a loaded element, e.g. ``res_bus``, only for the loaded elements).

        Parameters
        ----------
        net_id : int | str
            Network id.
        node_filter : dict | None, optional
            MongoDB query selecting the nodes of the subnet. ``{}`` loads the complete
            network (full-net mode): branches, switches, node elements and the tables
            sharing their index are then queried without ``$in`` lists of all loaded
            indices, which exceed MongoDB's 16 MB command limit for large networks.
            Unlike the node-filtered path, this also loads elements referring to
            missing nodes. Switches at a branch end are kept only if their branch is
            loaded, as in the node-filtered path.
        line_filter : dict | None, optional
            MongoDB query selecting the lines, instead of the lines connected to the nodes.
        include_results : bool, optional
            Whether result tables are loaded. Legacy, see ``load_spec``.
        add_edge_branches : bool | list, optional
            Whether branches with only one node in the subnet are loaded (True: all
            branch tables, list: these branch tables).
        geo_mode : str, optional
            Format of the geo columns: "string", "dict" or "shapely".
        variant : int | None, optional
            Variant to load.
        ignore_elements : Iterable[str], optional
            Tables not to load, besides the topology. Legacy, see ``load_spec``.
        additional_filters : dict[str, Callable[[PandaNet], dict]] | None, optional
            Tables loaded with a filter built from the net loaded so far.
        additional_edge_filters : dict | None, optional
            Deprecated, to be removed in 0.6.0: add the table to the sector's
            topology (``topology_schema`` / ``pipe_components``) and pass it in
            ``add_edge_branches``. Additional branch tables: ``(node columns, add as
            edge branch, filter function, node getter)`` per table.
        return_edge_branch_nodes : bool, optional
            Also return the nodes beyond the branches at the border of the subnet.
        load_spec : LoadSpec | None, optional
            Tables and columns to load. Replaces ``include_results`` and
            ``ignore_elements``, which can't be combined with it.

            - Tables: nodes, branches and switches are always loaded, they make up
              the subnet. Node elements and all other tables follow the spec.
            - Columns: the spec's selection applies to every table. The columns
              ``get_subnet`` reads itself are always loaded: the node columns of the
              branches and node elements and ``et`` of the switches.

        Returns
        -------
        PandaNet | tuple[PandaNet, list]
            The subnet, and the nodes beyond its border if ``return_edge_branch_nodes``.

        Raises
        ------
        ValueError
            If ``load_spec`` is combined with ``include_results=False`` or
            ``ignore_elements``.
        PandaHubError
            If the project has no network with this id.
        """
        if load_spec is not None and (not include_results or ignore_elements):
            msg = "pass either load_spec or include_results / ignore_elements to get_subnet, not both"
            raise ValueError(msg)
        db = self._get_project_database()
        meta = self._get_network_metadata(db, net_id)
        dtypes = meta["dtypes"]
        is_power = meta.get("sector", "power") == "power"
        if additional_filters is None:
            additional_filters = {}
        if additional_edge_filters is None:
            additional_edge_filters = {}
        elif additional_edge_filters:
            warnings.warn(
                "get_subnet(additional_edge_filters=...) is deprecated and will be removed in 0.6.0: add the table "
                "to the sector's topology (topology_schema / pipe_components) and pass it in add_edge_branches",
                DeprecationWarning,
                stacklevel=2,
            )
        filtered_elements = set(additional_filters.keys()) | set(additional_edge_filters.keys())
        net = pp.create_empty_network() if is_power else pps.create_empty_network()
        (
            node_name,
            branch_tables,
            branch_node_cols,
            special_filters,
            get_nodes_func,
            node_elements,
        ) = self._get_subnet_filter_data(filtered_elements, net, meta)
        switch = self._net_topology(meta).switch
        if load_spec is None:
            # ignore_elements never applied to the node elements
            load_spec = LoadSpec(
                results=include_results,
                skip_tables=frozenset(ignore_elements) - set(node_elements),
            )

        if db[self._collection_name_of_element(node_name)].find_one() is None:
            net["empty"] = True

        load_args = {"dtypes": dtypes, "variant": variant, "geo_mode": geo_mode}

        def load(table: str, filter: dict | None) -> None:  # noqa: A002
            projection = resolve_projection(load_spec, table)
            self.load_into_net(net, table, net_id, filter=filter, projection=projection, **load_args)

        # Add buses with filter
        if node_filter is not None:
            load(node_name, node_filter)
        nodes = net[node_name].index.tolist()
        full_net = node_filter == {}
        if isinstance(add_edge_branches, bool):
            add_edge_branches = branch_tables if add_edge_branches else []
        elif not isinstance(add_edge_branches, list):
            msg = "add_edge_branches must be a list or a boolean"
            raise ValueError(msg)
        for tbl, (node_cols, add_edge, filter_func, node_getter) in additional_edge_filters.items():
            branch_tables.append(tbl)
            branch_node_cols.append(tuple(node_cols))
            if add_edge:
                add_edge_branches.append(tbl)
            if filter_func is not None:
                special_filters[tbl] = filter_func
            get_nodes_func[tbl] = node_getter if node_getter is not None else get_nodes_from_element
        # the loader's needs: the subnet's tables, and the columns it reads to build it
        # (require unites the columns of a table listed twice)
        subnet_tables = {node_name, *branch_tables}
        for table, cols in zip(branch_tables, branch_node_cols, strict=False):
            load_spec = load_spec.require({table: include(*cols)})
        load_spec = load_spec.require({element: include(node_name) for element in node_elements})
        if switch is not None:
            switch_columns = include(switch.node_column, switch.element_column, switch.type_column)
            load_spec = load_spec.require({switch.table: switch_columns})
            subnet_tables.add(switch.table)
        load_spec = load_spec.require(tables=subnet_tables)
        branch_nodes = set()
        for branch_name, node_cols in zip(branch_tables, branch_node_cols, strict=False):
            if branch_name == "line" and line_filter is not None:
                branch_filter = line_filter
            elif full_net:
                # all branches and switches, see keep_switches_with_branch below
                branch_filter = None
            else:
                operator = "$or" if branch_name in add_edge_branches else "$and"
                # Add branch elements connected to at least one node
                branch_filter = {operator: [{b: {"$in": nodes}} for b in node_cols]}
                if branch_name in special_filters:
                    branch_filter = special_filters[branch_name](branch_filter)
            load(branch_name, branch_filter)
            get_nd_func = get_nodes_func[branch_name]
            branch_nodes.update(set(chain.from_iterable(get_nd_func(net, branch_name, node_cols))))
        branch_nodes_outside = []
        if branch_nodes:
            # Add buses on the other side of the branches
            branch_nodes_outside = list(map(int, branch_nodes - set(nodes)))
            load(node_name, {"index": {"$in": branch_nodes_outside}})
            nodes = net[node_name].index.tolist()
        if switch is not None and full_net:
            # all switches were loaded: drop those at the end of a branch that isn't
            keep_switches_with_branch(net, switch)
        elif switch is not None:
            # the switches at the ends of the loaded branches
            branch_filter = branch_switch_filter(switch, net)
            if branch_filter is not None:
                load(switch.table, branch_filter)
        # add all node elements that are connected to buses within the network
        for element in node_elements:
            if load_spec.loads_table(element):
                load(element, None if full_net else {node_name: {"$in": nodes}})
        # Add elements for which the user has provided a filter function
        for element, filter_func in additional_filters.items():
            if load_spec.loads_table(element):
                load(element, filter_func(net))
        # add all other collections
        collection_names = self.get_net_collections(db)
        for collection in collection_names:
            table_name = self._element_name_of_collection(collection)
            # skip all element tables that we have already added
            if table_name in filtered_elements or not load_spec.loads_table(table_name):
                continue
            # for tables that share an index with an element (e.g. load->res_load) load only relevant entries
            for element in filtered_elements:
                if shares_index_with(table_name, element):
                    element_filter = {"index": {"$in": net[element].index.tolist()}}
                    break
            else:
                # all other tables (e.g. std_types) are loaded without filter
                element = None
                element_filter = None
            if full_net and element is not None:
                # no $in list of all indices: load all rows, keep those of loaded elements
                load(table_name, None)
                if table_name in net and element in net:
                    net[table_name] = net[table_name][net[table_name].index.isin(net[element].index)]
            else:
                load(table_name, element_filter)
        self.deserialize_and_update_data(net, meta)
        self._set_component_list(net, meta)
        if return_edge_branch_nodes:
            return net, branch_nodes_outside
        return net

    def topology_tables(self, net_id: int | str) -> frozenset[str]:
        """Return the tables ``get_subnet`` builds a subnet from.

        Deprecated: use ``topology_schema(sector).tables``, which needs no database
        access.

        Parameters
        ----------
        net_id : int | str
            Network id.

        Returns
        -------
        frozenset[str]
            Element names of the network's topology tables.
        """
        warnings.warn(
            "topology_tables(net_id) is deprecated, use topology_schema(sector).tables",
            DeprecationWarning,
            stacklevel=2,
        )
        self.check_permission("read")
        meta = self._get_network_metadata(self._get_project_database(), net_id)
        return self._net_topology(meta).tables

    def pipe_components(self, sector: str) -> Sequence[ComponentClass]:  # noqa: ARG002 - for overrides
        """Return the pandapipes component classes of pipe networks of a sector.

        Override to use other or custom components, e.g. a subclass replacing a
        component (same table name) or a component with its own table. The list defines
        the topology of the sector's networks (``topology_schema``) and their
        ``component_list`` after loading.

        Parameters
        ----------
        sector : str
            Sector of the network as stored in its metadata, e.g. ``"gas"``.

        Returns
        -------
        Sequence[type[Component]]
            The components pandapipes registers in an empty network.
        """
        return public_pipe_components()

    def topology_schema(self, sector: str) -> TopologySchema:
        """Return the node, branch and node element tables of a sector.

        The same for full networks and subnets. Override to add tables that aren't
        pandapipes components or to change the power topology; for pipe components
        override ``pipe_components``.

        Parameters
        ----------
        sector : str
            Sector of the network as stored in its metadata; ``"power"`` or a pipe sector.

        Returns
        -------
        TopologySchema
            ``POWER_TOPOLOGY`` for power, otherwise derived from ``pipe_components``.
        """
        if sector == "power":
            return POWER_TOPOLOGY
        return pipe_topology(self.pipe_components(sector))

    @staticmethod
    def _decode_stored_components(metadata: dict) -> list[ComponentClass]:
        """Return the ``component_list`` stored with a pipe network.

        Parameters
        ----------
        metadata : dict
            Network metadata.

        Returns
        -------
        list[type[Component]]
            The stored component classes, empty if there is no stored list.
        """
        value = metadata.get("data", {}).get("component_list")
        if not isinstance(value, str):
            return []
        value = value.removeprefix("serialized_")
        return json.loads(value, cls=io_pp.PPJSONDecoder, registry_class=FromSerializableRegistryPpipe)

    def _stored_components(self, metadata: dict, stored: list[ComponentClass] | None = None) -> list[ComponentClass]:
        """Return the components of the ``component_list`` stored with a pipe network that are in use.

        Transition until the stored list is no longer read: components a network was
        written with keep working without overriding ``pipe_components``. A stored
        component is in use unless ``pipe_components`` provides a subclass of it for the
        same table (see ``stored_components_in_use``). Components in use that the hook
        doesn't provide raise a ``DeprecationWarning``, once per class.

        Parameters
        ----------
        metadata : dict
            Network metadata.
        stored : list[type[Component]] | None, optional
            The decoded stored list, if already at hand; decoded from ``metadata`` otherwise.

        Returns
        -------
        list[type[Component]]
            The stored component classes in use, empty if there is no stored list.
        """
        if stored is None:
            stored = self._decode_stored_components(metadata)
        if not stored:
            return []
        provided = self.pipe_components(metadata.get("sector"))
        in_use = stored_components_in_use(provided, stored)
        for component in set(in_use) - set(provided) - _warned_components:
            _warned_components.add(component)
            warnings.warn(
                f"component {component.__module__}.{component.__name__} is only known from the "
                "component_list stored with the network, which will no longer be read; "
                "override PandaHub.pipe_components to provide it",
                DeprecationWarning,
                stacklevel=3,
            )
        return in_use

    def _net_topology(self, metadata: dict) -> TopologySchema:
        """Return the topology of a network: its sector's schema plus stored components.

        Parameters
        ----------
        metadata : dict
            Network metadata.

        Returns
        -------
        TopologySchema
            ``topology_schema`` of the sector, with the tables of the stored components
            in use taking precedence.
        """
        sector = metadata.get("sector", "power")
        schema = self.topology_schema(sector)
        if sector == "power":
            return schema
        return schema.with_components(self._stored_components(metadata))

    def _set_component_list(self, net: PandaNet, metadata: dict) -> None:
        """Set the ``component_list`` of a loaded pipe network and create its missing tables.

        The components of ``pipe_components`` combined with the stored ones in use. If a
        list is stored, its order is kept (pandapipes builds its internal arrays in this
        order), other components follow. Each component without rows gets its empty
        table with the component's dtypes, so every table of the sector exists.

        Parameters
        ----------
        net : PandaNet
            Loaded network, changed in place; power networks are left unchanged.
        metadata : dict
            Network metadata.
        """
        sector = metadata.get("sector", "power")
        if sector == "power":
            return
        stored = self._decode_stored_components(metadata)
        in_use = self._stored_components(metadata, stored)
        components = merge_components(self.pipe_components(sector), in_use)
        stored_order = {component.table_name(): i for i, component in enumerate(stored)}
        components.sort(key=lambda component: stored_order.get(component.table_name(), len(stored_order)))
        set_component_list(net, components, create_tables=components)

    def _get_subnet_filter_data(self, filtered_elements: set, net: PandaNet, metadata: dict) -> tuple:  # noqa: ARG002 - for overrides
        """Return the node / branch table configuration of a network's sector for ``get_subnet``.

        The tables come from ``topology_schema``; override this method only to change
        how ``get_subnet`` filters or follows the branches.

        Parameters
        ----------
        filtered_elements : set
            Tables loaded with their own filter; the topology tables are added to it.
        net : PandaNet
            Empty network of the sector; not used, kept for overrides.
        metadata : dict
            Network metadata.

        Returns
        -------
        tuple
            ``(node_name, branch_tables, branch_node_cols, special_filters,
            get_nodes_func, node_elements)``.
        """
        is_power = metadata.get("sector", "power") == "power"
        return _subnet_filter_data(self._net_topology(metadata), filtered_elements, is_power=is_power)

    def _collection_name_of_element(self, element: str) -> str:
        """Get the project collection name for an element."""
        return f"net_{element}" if element not in ["variant", "_networks"] else element

    def _element_name_of_collection(self, collection: str) -> str:
        """Get the element name for a project collection."""
        return collection[4:] if collection.startswith("net_") else collection

    def write_network_to_db(
        self,
        net: PandaNet,
        name: str,
        sector="power",
        overwrite: bool = True,
        project_id: str | None = None,
        metadata: dict | None = None,
        skip_results: bool = False,
        net_id: int | str | None = None,
    ) -> dict:
        """
        Write a pandapower or pandapipes network to the database.

        A network is uniquely identified only by its net_id (multiple networks with the same name are allowed).
        If no net_id is passed, an incrementing integer id is generated.
        Raises an error if a passed net_id already exists in the database unless overwrite is set to True.


        Parameters
        ----------
        net:
            pandapower or pandapipes network
        name:
            name of the network
        sector:
            sector of the network
        overwrite:
            if True, an existing network with the same net_id will be overwritten
        project_id:
            id of the project (defaults to active project)
        metadata:
            additional metadata to be stored with the network
        skip_results:
            if True, results tables are not stored in the database
        net_id:
            id of the network. If None, a new integer id is generated

        Returns
        -------
        dict
            metadata of the created network
        """
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")
        db = self._get_project_database()
        networks_coll = db["_networks"]

        if net_id is None:
            net_id = self._get_int_index("_networks")
        else:
            try:
                networks_coll.insert_one({"_id": net_id})
            except DuplicateKeyError:
                if overwrite:
                    self.delete_network(net_id)
                    networks_coll.insert_one({"_id": net_id})
                else:
                    msg = f"Network with net_id {net_id} already exists"
                    raise PandaHubError(msg) from None

        networks_coll.update_one({"_id": net_id}, {"$set": {"name": name, "sector": sector}})

        data = {}
        dtypes = {}
        version_ = version.parse(self.get_project_version())
        for element, element_data in net.items():
            if skip_results and element.startswith("res"):
                continue
            if element.startswith("_"):
                continue
            if isinstance(element_data, pd.core.frame.DataFrame):
                # create type lookup
                dtypes[element] = get_dtypes(element_data, self._datatypes.get(element))
                if element_data.empty:
                    continue
                element_df = element_data.copy(deep=True)
                if element not in self._elements_without_vars:
                    if "var_type" in element_df:
                        element_df["var_type"] = element_df["var_type"].fillna("base")
                    else:
                        element_df["var_type"] = "base"
                        element_df["not_in_var"] = np.empty((len(element_df.index), 0)).tolist()
                        element_df["variant"] = None
                element_records = convert_element_to_dict(element_df, net_id, self._datatypes.get(element))
                self._write_element_to_db(db, element, element_records)

            else:
                serialized = serialize_object_data(element, element_data, version_)
                if serialized:
                    data[element] = serialized

        # write network metadata
        network_data = {
            "dtypes": dtypes,
            "data": data,
        }
        if metadata is not None:
            network_data.update(metadata)
        networks_coll.update_one({"_id": net_id}, {"$set": network_data})
        return network_data | {"_id": net_id}

    def _write_net_collections_to_db(self, db, collections) -> None:
        for element, element_data in collections.items():
            self._write_element_to_db(db, element, element_data)

    def _write_element_to_db(self, db, element_type: str, element_data) -> None:
        existing_collections = set(db.list_collection_names())
        collection_name = self._collection_name_of_element(element_type)
        if len(element_data) > 0:
            if collection_name not in existing_collections:
                self._create_mongodb_indexes(collection=collection_name)
            db[collection_name].insert_many(element_data, ordered=False)
            # print(f"\nFAILED TO WRITE TABLE '{element_type}' TO DATABASE! (details above)")

    def delete_network(self, net_id) -> None:
        """Delete a network and all its element collections from the database."""
        if net_id is None:
            msg = "No net_id was passed"
            raise PandaHubError(msg, 404)
        db = self._get_project_database()
        collection_names = self.get_net_collections(db)
        for collection_name in collection_names:
            db[collection_name].delete_many({"net_id": net_id})
        db["_networks"].delete_one({"_id": net_id})

    def delete_network_by_name(self, name: str) -> None:
        """Delete a network by name from the active project database."""
        self.check_permission("write")
        db = self._get_project_database()
        net_id = self._get_net_id_from_name(name, db)
        if net_id is None:
            msg = f"Network with name {name} does not exist"
            raise PandaHubError(msg, 404)
        self.delete_network(net_id)

    def network_with_name_exists(self, name: str) -> bool:
        """Return True if a network with the given name exists in the active project."""
        self.check_permission("read")
        db = self._get_project_database()
        return self._network_with_name_exists(name, db)

    def _get_net_id_from_name(self, name: str, db):
        metadata = db["_networks"].find({"name": name}).to_list()
        if len(metadata) > 1:
            msg = f"Multiple networks with the name {metadata[0]['name']} found in the database. Use the corresponding function which selects the network by net_id instead."
            raise PandaHubError(msg)
        return None if len(metadata) == 0 else metadata[0]["_id"]

    def _network_with_name_exists(self, name: str, db) -> bool:
        return self._get_net_id_from_name(name, db) is not None

    def get_net_collections(self, db=None, with_areas: bool = True) -> list[str]:
        """Return names of all network element collections in the project database."""
        if db is None:
            db = self.get_project_database()
        collection_filter = {"name": {"$regex": "^net_"}} if with_areas else {"name": {"$regex": "^net_.*(?<!area)$"}}
        return db.list_collection_names(filter=collection_filter)

    def _get_network_metadata(self, db: Database, net_id: int | str) -> dict:
        """Return the metadata document of a network.

        Parameters
        ----------
        db : Database
            Project database.
        net_id : int | str
            Network id.

        Returns
        -------
        dict
            The network's document in ``_networks``.

        Raises
        ------
        PandaHubError
            If the project has no network with this id (status 404).
        """
        meta = db["_networks"].find_one({"_id": net_id})
        if meta is None:
            msg = f"Network {net_id!r} not found"
            raise PandaHubError(msg, 404)
        return meta

    def _add_element_from_collection(
        self,
        net,
        db,  # noqa: ARG002 - kept for callers passing it; load_table uses the active project database
        element_type: str,
        net_id,
        filter=None,  # noqa: A002
        include_results: bool = True,
        only_tables=None,
        geo_mode: str = "string",
        variant=None,
        dtypes=None,
        columns: list[str] | None = None,
        exclude_columns: list[str] | None = None,
    ) -> None:
        """
        Load one element table from the database into ``net``.

        Parameters
        ----------
        db : Database
            Unused, kept for compatibility: the table and the metadata are read from
            the active project database.
        columns : list[str] or None, optional
            If given, restricts the mongodb query to these properties, so
            columns not listed here are never fetched or added to the
            resulting DataFrame. ``index`` and ``net_id`` are always
            included regardless of this list, since they are required
            internally (indexing, `_id`/`net_id` cleanup). Properties that
            are only post-processed together (e.g. `q_max_characteristic`
            and `q_min_characteristic`) must both be included or both
            omitted. ``None`` (default) fetches every stored property.
        exclude_columns : list[str] or None, optional
            If given, all stored properties except these are fetched, e.g. to
            leave out large embedded documents. ``index`` and ``net_id`` can't
            be excluded. The same rule for properties post-processed together
            applies. Can't be combined with ``columns``.

        Raises
        ------
        ValueError
            If both ``columns`` and ``exclude_columns`` are given.
        """
        if columns is not None and exclude_columns is not None:
            msg = "columns and exclude_columns can't be combined"
            raise ValueError(msg)
        if only_tables is not None and element_type not in only_tables:
            return
        if not include_results and element_type.startswith("res_"):
            return
        projection = None
        if columns is not None:
            projection = list(columns)
        elif exclude_columns:
            projection = dict.fromkeys(exclude_columns, 0)
        self.load_into_net(
            net,
            element_type,
            net_id,
            filter=filter,
            projection=projection,
            dtypes=dtypes,
            variant=variant,
            geo_mode=geo_mode,
        )

    def load_table(
        self,
        net_id: int | str,
        table: str,
        *,
        filter: dict | None = None,  # noqa: A002
        projection: list[str] | dict[str, int] | None = None,
        dtypes: dict | None = None,
        variant: int | None = None,
        geo_mode: str = "dict",
    ) -> pd.DataFrame | None:
        """Load one element table of a network.

        Only loads: whether a table should be loaded at all is up to the caller (see
        ``LoadSpec.loads_table``).

        Parameters
        ----------
        net_id : int | str
            Network id.
        table : str
            Element name of the table, e.g. ``"line"``.
        filter : dict | None, optional
            Additional MongoDB query, combined with the network and variant filter.
        projection : list[str] | dict[str, int] | None, optional
            Columns to load (list) or to leave out (``{column: 0}``), e.g. from
            ``resolve_projection``; all columns if None. ``index`` and ``net_id``
            are always loaded. Columns post-processed together
            (``q_max_characteristic`` / ``q_min_characteristic``) must be loaded
            together.
        dtypes : dict | None, optional
            ``dtypes`` of the network metadata (all tables). Pass it when loading
            several tables; if None, it is read from the metadata once data was found.
        variant : int | None, optional
            Variant to load.
        geo_mode : str, optional
            Format of the geo columns: "dict", "string" or "shapely", by default "dict".

        Returns
        -------
        pd.DataFrame | None
            The table indexed by ``index``, without ``_id`` and ``net_id``, or None if
            no rows match.
        """
        query = _merge_queries({"net_id": net_id, **self.get_variant_filter(variant)}, filter)
        if isinstance(projection, list):
            projection = list(dict.fromkeys([*projection, "index", "net_id"]))
        elif projection:
            projection = {column: 0 for column in projection if column not in ("index", "net_id")} or None
        data = self.get_project_collection(table, from_element_name=True).find(query, projection=projection).to_list()
        if len(data) == 0:
            return None
        if dtypes is None:
            db = self._get_project_database()
            dtypes = db["_networks"].find_one({"_id": net_id}, projection={"dtypes"})["dtypes"]
        df = pd.DataFrame.from_records(data, index="index")
        if table in dtypes:
            dtypes_found_columns = {column: dtype for column, dtype in dtypes[table].items() if column in df.columns}
            df = df.astype(dtypes_found_columns, errors="ignore")
        df.index.name = None
        df = df.drop(columns=["_id", "net_id"])
        df = df.sort_index()
        convert_geojsons(df, geo_mode)
        if "object" in df.columns:
            df["object"] = df["object"].apply(json_to_object)
        if "q_max_characteristic" in df.columns:
            df["q_max_characteristic"] = df["q_max_characteristic"].apply(json_to_object)
            df["q_min_characteristic"] = df["q_min_characteristic"].apply(json_to_object)
        return df

    def load_into_net(
        self,
        net: PandaNet,
        table: str,
        net_id: int | str,
        *,
        filter: dict | None = None,  # noqa: A002
        projection: list[str] | dict[str, int] | None = None,
        dtypes: dict | None = None,
        variant: int | None = None,
        geo_mode: str = "dict",
    ) -> None:
        """Load one element table and add its rows to ``net``.

        ``load_table`` followed by ``merge_into_net``: rows already in ``net`` are
        kept. Override to post-process every table added to a network.

        Parameters
        ----------
        net : PandaNet
            Network the rows are added to.
        table : str
            Element name of the table, e.g. ``"line"``.
        net_id : int | str
            Network id.
        filter : dict | None, optional
            Additional MongoDB query, combined with the network and variant filter.
        projection : list[str] | dict[str, int] | None, optional
            Columns to load (list) or to leave out (``{column: 0}``); all if None.
        dtypes : dict | None, optional
            ``dtypes`` of the network metadata (all tables), see ``load_table``.
        variant : int | None, optional
            Variant to load.
        geo_mode : str, optional
            Format of the geo columns: "dict", "string" or "shapely", by default "dict".
        """
        df = self.load_table(
            net_id,
            table,
            filter=filter,
            projection=projection,
            dtypes=dtypes,
            variant=variant,
            geo_mode=geo_mode,
        )
        if df is not None:
            merge_into_net(net, table, df)

    # -------------------------
    # Net element handling
    # -------------------------

    def get_net_value_from_db(self, net_id, element_type: str, element_index, parameter: str, variant=None, project_id: ProjectID | None = None):
        """Return the value of a single field from one network element in the database."""
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")

        collection = self._collection_name_of_element(element_type)
        dtypes = self._datatypes.get(element_type)

        variant_filter = self.get_variant_filter(variant)
        documents = (
            self.project_db[collection].find({"index": element_index, "net_id": net_id, **variant_filter}).to_list()
        )
        if len(documents) == 1:
            document = documents[0]
        elif len(documents) == 0:
            msg = "Element doesn't exist"
            raise PandaHubError(msg, 404)
        else:
            msg = "Multiple elements found"
            raise PandaHubError(msg, 404)
        if parameter not in document:
            msg = "Parameter doesn't exist"
            raise PandaHubError(msg, 404)
        if dtypes is not None and parameter in dtypes:
            return dtypes[parameter](document[parameter])
        return document[parameter]

    def delete_element(self, net_id, element_type, element_index, variant=None, project_id: ProjectID | None = None) -> dict:
        """
        Delete an element from the database.

        Parameters
        ----------
        net_id: str or int
            Network to add elements to, either a name or numeric id
        element_type: str
            Name of the element type (e.g. bus, line)
        element_index: int
            Index of the element to delete
        project_id: str or None
            ObjectId (as str) of the project in which the network is stored. Defaults to current active project if None
        variant: int or None
            Variant index if elements should be created in a variant

        Returns
        -------
        dict
            The deleted element as dict with all fields
        """
        return self.delete_elements(
            net_id=net_id,
            element_type=element_type,
            element_indexes=[element_index],
            variant=variant,
            project_id=project_id,
        )[0]

    def delete_elements(
        self,
        net_id: int | str,
        element_type: str,
        element_indexes: list[int],
        variant: int | None = None,
        project_id: str | None = None,
    ) -> list[dict]:
        """
        Delete multiple elements of the same type from the database.

        Parameters
        ----------
        net_id: str or int
            Network to add elements to, either a name or numeric id
        element_type: str
            Name of the element type (e.g. bus, line)
        element_indexes: list of int
            Indexes of the elements to delete
        project_id: str or None
            ObjectId (as str) of the project in which the network is stored. Defaults to current active project if None
        variant: int or None
            Variant index if elements should be created in a variant

        Returns
        -------
        list
            A list of deleted elements as dicts with all fields
        """
        if not isinstance(element_indexes, list):
            msg = "Parameter element_indexes must be a list of ints!"
            raise TypeError(msg)
        self.validate_variant(variant, element_type)
        if project_id:
            self.set_active_project_by_id(project_id)

        self.check_permission("write")
        db = self._get_project_database()
        collection = self._collection_name_of_element(element_type)

        element_filter = {
            "index": {"$in": element_indexes},
            "net_id": int(net_id),
            **self.get_variant_filter(variant),
        }

        deletion_targets = db[collection].find(element_filter).to_list()
        if not deletion_targets:
            return []

        if variant is not None:
            delete_ids_variant, delete_ids = [], []
            for target in deletion_targets:
                delete_ids_variant.append(target["_id"]) if target["var_type"] == "base" else delete_ids.append(
                    target["_id"]
                )
            db[collection].update_many(
                {"_id": {"$in": delete_ids_variant}},
                {"$addToSet": {"not_in_var": variant}},
            )
        else:
            delete_ids = [target["_id"] for target in deletion_targets]
        db[collection].delete_many({"_id": {"$in": delete_ids}})
        return deletion_targets

    def set_net_value_in_db(
        self,
        net_id,
        element_type: str,
        element_index,
        parameter: str,
        value,
        variant=None,
        project_id: ProjectID | None = None,
    ) -> dict | None:
        """Set a single field value on one network element in the database."""
        self.validate_variant(variant, element_type)
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")
        db = self._get_project_database()
        dtypes = self._datatypes.get(element_type)
        if value is not None and dtypes is not None and parameter in dtypes:
            value = dtypes[parameter](value)
        collection = self._collection_name_of_element(element_type)
        element_filter = {
            "index": element_index,
            "net_id": int(net_id),
            **self.get_variant_filter(variant),
        }
        document = db[collection].find_one({**element_filter})
        if not document:
            msg = f"No element '{element_type}' to change with index '{element_index}' in this variant"
            raise UserWarning(msg)

        old_value = document.get(parameter, None)
        if old_value == value:
            logger.warning(f'Value "{value}" for "{parameter}" identical to database element - no change applied')
            return None
        if "." in parameter:
            key, subkey = parameter.split(".")
            document[key][subkey] = value
        else:
            document[parameter] = value

        if variant is None:
            db[collection].update_one(
                {**element_filter, **self.base_variant_filter},
                {"$set": {parameter: value}},
            )
        elif document["var_type"] == "base":
            base_variant_id = document.pop("_id")
            db[collection].update_one({"_id": base_variant_id}, {"$addToSet": {"not_in_var": variant}})
            document.update(var_type="change", variant=variant, changed_fields=[parameter])
            insert_result = db[collection].insert_one(document)
            document["_id"] = insert_result.inserted_id
        else:
            update_dict = {"$set": {parameter: value, "not_in_var": []}}
            if document["var_type"] == "change":
                update_dict["$addToSet"] = {"changed_fields": parameter}
            db[collection].update_one({"_id": document["_id"]}, update_dict)
        return {
            "document": document,
            parameter: {"previous": old_value, "current": value},
        }

    def set_object_attribute(
        self,
        net_id,
        element_type: str,
        element_index,
        parameter: str,
        value,
        variant=None,
        project_id: ProjectID | None = None,
    ) -> None:
        """Set an attribute on a serialized object stored in a network element."""
        self.validate_variant(variant, element_type)
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")
        db = self._get_project_database()
        dtypes = self._datatypes.get(element_type)
        if dtypes is not None and parameter in dtypes:
            value = dtypes[parameter](value)
        collection = self._collection_name_of_element(element_type)

        js = db[collection].find({"index": element_index, "net_id": net_id}).to_list(1)
        obj = json_to_object(js["object"])
        setattr(obj, parameter, value)
        db[collection].update_one(
            {"index": element_index, "net_id": net_id},
            {"$set": {"object._object": obj.to_json()}},
        )

        element_filter = {"index": element_index, "net_id": int(net_id)}

        if variant is None:
            document = db[collection].find_one({**element_filter, **self.base_variant_filter})
            obj = json_to_object(document["object"])
            setattr(obj, parameter, value)
            db[collection].update_one(
                {**element_filter, **self.base_variant_filter},
                {"$set": {"object._object": obj.to_json()}},
            )
        else:
            element_filter = {**element_filter, **self.get_variant_filter(variant)}
            document = db[collection].find_one({**element_filter})
            if not document:
                msg = f"No element '{element_type}' to change with index '{element_index}' in this variant"
                raise UserWarning(msg)
            obj = json_to_object(document["object"])
            setattr(obj, parameter, value)
            if document["var_type"] == "base":
                base_variant_id = document.pop("_id")
                db[collection].update_one({"_id": base_variant_id}, {"$addToSet": {"not_in_var": variant}})
                document["object"]["_object"] = obj
                document["var_type"] = "change"
                db[collection].insert_one(document)
            else:
                db[collection].update_one({"_id": document["_id"]}, {"$set": {"object._object": obj}})

    def create_element(
        self,
        net_id: int | str,
        element_type: str,
        element_index: int,
        element_data: dict,
        variant=None,
        project_id: ProjectID | None = None,
    ) -> dict:
        """
        Create an element in the database.

        Parameters
        ----------
        net_id: str or int
            Network to add elements to, either as name or numeric id
        element_type: str
            Name of the element type (e.g. bus, line)
        element_index: int
            Index of the element to add
        element_data: dict
            Field-value dict to create element from
        project_id: str or None
            ObjectId (as str) of the project in which the network is stored. Defaults to current active project if None
        variant: int or None
            Variant index if elements should be created in a variant

        Returns
        -------
        dict
            The created element (element_data with added _id field)
        """
        return self.create_elements(
            net_id=net_id,
            element_type=element_type,
            elements_data=[{"index": element_index, **element_data}],
            variant=variant,
            project_id=project_id,
        )[0]

    def create_elements(
        self,
        net_id: int | str,
        element_type: str,
        elements_data: list[dict],
        variant: int | None = None,
        project_id: str | None = None,
    ) -> list[dict]:
        """
        Create multiple elements of the same type in the database.

        Parameters
        ----------
        net_id: str or int
            Network to add elements to, either a name or numeric id
        element_type: str
            Name of the element type (e.g. bus, line)
        elements_data: list of dict
            Field-value dicts to create elements from - must include a valid "index" field!
        project_id: str or None
            ObjectId (as str) of the project in which the network is stored. Defaults to current active project if None
        variant: int or None
            Variant index if elements should be created in a variant

        Returns
        -------
        list
            A list of the created elements (elements_data with added _id fields)
        """
        self.validate_variant(variant, element_type)
        if project_id:
            self.set_active_project_by_id(project_id)
        self.check_permission("write")
        db = self._get_project_database()
        if variant is None:
            var_data = {"var_type": "base", "not_in_var": [], "variant": None}
        else:
            var_data = {"var_type": "addition", "not_in_var": [], "variant": variant}
        net_doc = db["_networks"].find_one({"_id": net_id})
        data = []
        for elm_data in elements_data:
            self._add_missing_defaults(element_type, elm_data, net_doc)
            self._ensure_dtypes(element_type, elm_data)
            data.append({**elm_data, **var_data, "net_id": net_id})
        collection = self._collection_name_of_element(element_type)
        db[collection].insert_many(data, ordered=False)
        return data

    def _add_missing_defaults(self, element_type: str, element_data: dict, net_doc) -> None:
        func_str = f"create_{element_type}"
        package = pp if net_doc["sector"] == "power" else pps
        if not hasattr(package, func_str):
            return
        create_func = getattr(package, func_str)
        sig = signature(create_func)
        params = sig.parameters

        for par, data in params.items():
            if par in ["net", "kwargs"]:
                continue
            if par in element_data:
                continue
            if data.default == _empty:
                continue
            element_data[par] = data.default

        if element_type in ["line", "trafo", "trafo3w"]:
            # add standard type values
            std_type = element_data["std_type"]
            if net_doc is not None:
                # std_types = json.loads(net_doc["data"]["std_types"], cls=io_pp.PPJSONDecoder)[element_type]
                std_types = net_doc["data"]["std_types"]
                if std_type in std_types:
                    element_data.update(std_types[std_type])

            # add needed parameters not defined in standard type
            if element_type == "line" and "g_us_per_km" not in element_data:
                element_data["g_us_per_km"] = 0
        if element_type in ["sink", "source"] and "mdot_kg_per_s" not in element_data:
            element_data["mdot_kg_per_s"] = None

    def _ensure_dtypes(self, element_type: str, data: dict) -> None:
        dtypes = self._datatypes.get(element_type)
        if dtypes is None:
            return
        for key, val in data.items():
            if val is not None and key in dtypes and dtypes[key] is not object:
                data[key] = dtypes[key](val)

    def _create_mongodb_indexes(self, project_id: str | None = None, collection: Optional["str"] = None) -> None:
        """
        Create indexes on mongodb collections. Indexes are defined in pandahub.lib.mongodb_indexes.

        Parameters
        ----------
        project_id: str or None
            Project to create indexes in - if None, current active project is used.
        collection: str or None
            Single collection to create index for - if None, alle defined Indexes are created.

        Returns
        -------
        None
        """
        project_db = self.mongo_client[str(project_id)] if project_id else self._get_project_database()
        if collection:
            if collection in self.mongodb_indexes:
                indexes_to_set = {collection: self.mongodb_indexes[collection]}
            else:
                return
        else:
            indexes_to_set = self.mongodb_indexes
        for coll_name, indexes in indexes_to_set.items():
            logger.info(f"creating indexes in {coll_name} collection")
            project_db[coll_name].create_indexes(indexes)

    def _get_int_index(
        self, collection: str, index_field: str = "_id", query_filter: dict | None = None, retries: int = 10
    ) -> int:
        """Create a document in a collection with an incrementing integer value for the index_field key.

        ! This function expects a unique index set in the database on collection.index_field, compound with the keys in query_filter (if not None) !

        Parameters
        ----------
        collection:
            The collection to create the document in.
        index_field:
            The field holding the incrementing integer index.
        query_filter:
            A query filter to apply when searching for the highest existing index.
        retries:
            Number of retries to create the index in case of a race condition.

        Returns
        -------
            The value of the created index.
        """
        query_filter = query_filter if query_filter is not None else {}
        coll = self.get_project_collection(collection)
        for _ in range(retries):
            try:
                max_index_doc = next(
                    coll.find(query_filter, projection={index_field: 1}).sort(index_field, -1).limit(1), None
                )
                index = 0 if max_index_doc is None else int(max_index_doc[index_field]) + 1
                coll.insert_one({index_field: index})
                break
            except DuplicateKeyError:
                continue
        else:
            msg = f"Failed to create integer index for field {index_field} in {collection}!"
            raise PandaHubError(msg)
        return index

    # -------------------------
    # Variants
    # -------------------------

    def create_variant(
        self,
        net_id: int,
        name: str | None = None,
        default_name: str = "Variant",
        index: int | None = None,
    ) -> dict:
        """Create a new variant for the given network and return its metadata dict."""
        db = self._get_project_database()
        if index is None:
            index = self._get_int_index("variant", index_field="index", query_filter={"net_id": net_id})

        if name is None:
            name = f"{default_name}  {index + 1}"
        now = int(time.time())
        variant = {
            "net_id": net_id,
            "index": index,
            "name": name,
            "date_created": now,
            "date_changed": now,
        }
        db["variant"].insert_one(variant)
        del variant["_id"]
        return variant

    def delete_variant(self, net_id: int, index: int) -> None:
        """Delete a variant and all its element changes/additions from the database."""
        db = self._get_project_database()
        collection_names = self.get_net_collections(db)
        for coll in collection_names:
            # remove references to deleted objects
            db[coll].update_many(
                {"net_id": net_id, "var_type": "base", "not_in_var": index},
                {"$pull": {"not_in_var": index}},
            )
            # remove changes and additions
            db[coll].delete_many(
                {
                    "net_id": net_id,
                    "var_type": {"$in": ["change", "addition"]},
                    "variant": index,
                }
            )
        # delete variant
        db["variant"].delete_one({"net_id": net_id, "index": index})

    def update_variant(self, net_id: int, index: int, data: dict) -> None:
        """Update fields on an existing variant document."""
        db = self._get_project_database()
        db["variant"].update_one({"net_id": net_id, "index": index}, {"$set": data})

    def get_variant_filter(self, variant: int | None) -> dict:
        """
        Create a mongodb query filter to retrieve pandapower elements for the given variant(s).

        Parameters
        ----------
        variant : int or None
                None represent the base variant, ints specify variant indices.

        Returns
        -------
        dict
            mongodb query filter for the given variant
        """
        self.validate_variant(variant)
        if variant is None:
            return self.base_variant_filter
        return {
            "$or": [
                {"var_type": "base", "not_in_var": {"$ne": variant}},
                {"var_type": {"$in": ["change", "addition"]}, "variant": variant},
            ]
        }

    def validate_variant(self, variant: int | None, element_type: str | None = None) -> None:
        """Raise a ValueError if variant is not int | None or element_type does not support variants."""
        validate_variant_type(variant)
        if element_type is not None and variant is not None and element_type in self._elements_without_vars:
            msg = f"{element_type} does not support variants"
            raise ValueError(msg)

    # -------------------------
    # Bulk operations
    # -------------------------

    def bulk_write_to_db(self, data: list, collection_name: str = "tasks", global_database: bool = False, project_id: ProjectID | None = None) -> None:
        """Write any number of documents to the database at once.

        Check if any document with the same _id already exists in the database. Already existing
        _ids will be replaced with the according new document.

        Parameters
        ----------
        data : list
            List of all documents that shall be added to the database.
        project : str
            Name of the database.
        collection_name : str
            Name of the collection the new documents shall be added to.

        Returns
        -------
        None.

        """
        if project_id:
            self.set_active_project_by_id(project_id)

        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("write")
            db = self._get_project_database()
        if self.collection_is_timeseries(
            collection_name=collection_name,
            project_id=project_id,
            global_database=global_database,
        ):
            msg = "Bulk write is not fully supported for timeseries collections in MongoDB"
            raise NotImplementedError(msg)

        operations = [
            ReplaceOne(
                replacement=d,
                filter={"_id": d["_id"]},
                upsert=True,
            )
            for d in data
        ]
        db[collection_name].bulk_write(operations)

    def bulk_update_in_db(
        self,
        data: list,
        document_ids: list,
        collection_name: str = "tasks",
        global_database: bool = False,
        project_id: ProjectID | None = None,
    ) -> None:
        """Update any number of documents in the database at once, according to their document_ids.

        Parameters
        ----------
        data : list
            List of all documents that shall be added to the database.
        document_ids : list
            Contains the ids of the documents to be updated in the same order as they are
            in the **data** variable.
        project : str
            Name of the database that the orignial timeseries is in.
        collection_name : str
            Name of the collection that the orignial timeseries is in.

        Returns
        -------
        None.

        """
        if project_id:
            self.set_active_project_by_id(project_id)
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("write")
            db = self._get_project_database()
        operations = {}
        operations["UpdateOne"] = []
        for i, d in enumerate(data):
            operations["UpdateOne"].append(
                {
                    "filter": {"_id": document_ids[i]},
                    "update": {"$push": d},
                    "upsert": False,
                }
            )

        db[collection_name].bulk_write(operations)

    # -------------------------
    # Timeseries
    # -------------------------

    def write_timeseries_to_db(
        self,
        timeseries,
        data_type: str,
        ts_format: str = "timestamp_value",
        compress_ts_data: bool = False,
        global_database: bool = False,
        collection_name: str = "timeseries",
        project_id: ProjectID | None = None,
        **kwargs,
    ):
        """Write a timeseries to a MongoDB database.

        The timeseries must be provided as a pandas Series with the timestamps as
        an index. The timeseries will be represented by a dict, that contains all
        metadata on the first level. The element_type and data_type of the
        timeseries are required metadata, netname and element_index are optional.
        Additionally, arbitrary kwargs can be added. The timeseires itself can be
        accessed with the attribute 'timeseries_data'.

        By default, the document will have an _id generated based on its metadata
        using the function get_document_hash but an _id provided by the user as a
        kwarg will not be overwritten.

        If a timeseries document with the same _id already exists in the specified
        database collection, it will be replaced by the new one.

        Parameters
        ----------
        timeseries : pandas.Series
            A timeseries with the timestamps as index.
        data_type : str
            Type and unit the timeseries values' are given in. The recommended format
            is <type>_<unit> (e.g. p_mw).
        element_type : str
            Kind of element the timeseries belongs to (load/sgen).
            The default is None.
        project : str
            Name of the database. The default is None.
        collection_name : str
            Name of the collection the timeseries document shall be added to.
            The default is None.
        netname : str, optional
            Name of the network the timeseries belongs to. Is only added to the
            document if any value is specified. The default is None.
        element_index : int (could also be str, but int is recommended), optional
            The index of the element the timeseries belongs to. Is only added to the
            document if any value is specified. The default is None.
        return_id : bool
            if True returns the _id of the document that was written to the
            database. The default is False.
        **kwargs :
            Any additional metadata that shall be added to the document.

        Returns
        -------
        _id: timeseries _id

        """
        if timeseries.empty:
            return None
        if project_id:
            self.set_active_project_by_id(project_id)
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("write")
            db = self._get_project_database()
        if self.collection_is_timeseries(collection_name, project_id, global_database):
            # get metadata dictionary based on the input arguments
            metadata = get_metadata_for_timeseries_collections(db, data_type=data_type, **kwargs)
            _id = metadata["_id"]
            start = timeseries.index.min()
            end = timeseries.index.max()
            # delete overlapping timeseries already in the database
            query = {"metadata._id": _id, "timestamp": {"$gte": start, "$lte": end}}
            db[collection_name].delete_many(query)
            # create new timeseries documents
            if isinstance(timeseries, pd.Series):
                documents = [
                    {"metadata": metadata, "timestamp": idx, "value": value} for idx, value in timeseries.items()
                ]
            elif isinstance(timeseries, pd.DataFrame):
                documents = [
                    {"metadata": metadata, "timestamp": idx, **row.to_dict()} for idx, row in timeseries.iterrows()
                ]

            timeseries_db_is_empty = db[collection_name].find_one() is None
            metadata_collection_name = collection_name + "_metadata"
            timeseries_metadata_exists = metadata_collection_name in db.list_collection_names()

            db[collection_name].insert_many(documents)
            if timeseries_db_is_empty or timeseries_metadata_exists:
                meta_col = db[metadata_collection_name]
                max_value = np.nanmax(timeseries.to_numpy())
                min_value = np.nanmin(timeseries.to_numpy())
                id_match = {"_id": _id}
                if meta_col.find_one(id_match) is None:
                    meta_col.insert_one(
                        {
                            "first_timestamp": start,
                            "min_value": min_value,
                            "last_timestamp": end,
                            "max_value": max_value,
                            **metadata,
                        }
                    )
                else:
                    meta_col.update_one(
                        id_match,
                        {
                            "$min": {
                                "first_timestamp": start,
                                "min_value": min_value,
                            },  # only updates if start < current
                            "$max": {"last_timestamp": end, "max_value": max_value},  # only updates if end > current
                        },
                    )
            return _id
        document = create_timeseries_document(
            timeseries=timeseries,
            data_type=data_type,
            ts_format=ts_format,
            compress_ts_data=compress_ts_data,
            **kwargs,
        )
        db[collection_name].replace_one({"_id": document["_id"]}, document, upsert=True)
        logger.debug("document with _id {document['_id']} added to database")
        return document["_id"]

    def bulk_write_timeseries_to_db(
        self,
        timeseries,
        data_type: str,
        meta_frame=None,
        ts_format: str = "timestamp_value",
        compress_ts_data: bool = False,
        global_database: bool = False,
        collection_name: str = "timeseries",
        project_id: ProjectID | None = None,
        **kwargs,
    ) -> list:
        """Write a pandas DataFrame containing multiple timeseries to a MongoDB database.

        Write timeseries of the same element_type and data_type at once
        (e.g. all p_mw timeseries of all loads in a grid).
        The element_type and data_type of the timeseries are required metadata,
        the netname is optional.
        Additionally, arbitrary kwargs can be added. All these attributed will be
        the same for all timeseries documents created from this dataframe!

        The element_index for each timeseries will be set to the value that is given
        by the column name of its DataFrame column.


        Parameters
        ----------
        timeseries : pandas.DataFrame
            A DataFrame of timeseries with the timestamps as index.
        data_type : str
            Type and unit the timeseries values' are given in. The recommended format
            is <type>_<unit> (e.g. p_mw).
        element_type : str
            Kind of element the timeseries belongs to (load/sgen).
        project : str
            Name of the database.
        collection_name : str
            Name of the collection the timeseries document shall be added to.
        netname : str, optional
            Name of the network the timeseries belongs to. Is only added to the
            document if any value is specified. The default is None.
        meta_frame = pandas.DataFrame
            A DataFrame of meta_data for the timeseries.
            The index must equal the columns of the timeseries DataFrame.
        return_ids : bool
            if True returns the _id fields of the documents that were written
            to the database. The default is False.
        **kwargs :
            Any additional metadata that shall be added to the document.

        Returns
        -------
        document _ids if return_id = True.

        """
        documents = []
        if project_id:
            self.set_active_project_by_id(project_id)
        if self.collection_is_timeseries(collection_name, project_id, global_database):
            msg = "Not implemented yet for timeseries collections"
            raise NotImplementedError(msg)
        for col in timeseries.columns:
            args = {**kwargs, **meta_frame.loc[col]} if meta_frame is not None else kwargs
            doc = create_timeseries_document(
                timeseries[col],
                data_type,
                ts_format=ts_format,
                compress_ts_data=compress_ts_data,
                element_index=col,
                **args,
            )
            documents.append(doc)
        self.bulk_write_to_db(documents, collection_name=collection_name, global_database=global_database)
        logger.debug(f"{len(documents)} documents added to database")
        return [d["_id"] for d in documents]

    def update_timeseries_in_db(
        self,
        new_ts_content,
        document_id,
        collection_name: str = "timeseries",
        global_database: bool = False,
        project_id: ProjectID | None = None,
    ) -> None:
        """Append a timeseries to an existing timeseries document in the MongoDB database.

        The timeseries to be added must be provided as a pandas Series with the
        timestamps as an index. A document_id must be provided, which identifies
        the existing timeseries that the new timeseries is to be added to.


        Parameters
        ----------
        new_ts_content : pandas.Series
            A timeseries with the timestamps as index.
        document_id: str
            The id of an already existing timeseries document in the database.
        project : str
            Name of the database that the orignial timeseries is in.
        collection_name : str
            Name of the collection that the orignial timeseries is in.


        Returns
        -------
        None.

        """
        if project_id:
            self.set_active_project_by_id(project_id)
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("write")
            db = self._get_project_database()
        ts_update = {"timeseries_data": {"$each": convert_timeseries_to_subdocuments(new_ts_content)}}
        db[collection_name].update_one(
            {"_id": document_id},
            {"$push": ts_update},
        )
        # logger.info("document updated in database")

    def bulk_update_timeseries_in_db(
        self,
        new_ts_content,
        document_ids: list,
        project_id: ProjectID | None = None,
        collection_name: str = "timeseries",
        global_database: bool = False,
    ) -> None:
        """
        Append a pandas DataFrame containing multiple timeseries to existing timeseries documents in MongoDB.

        For timeseries of the same element_type and data_type at once,
        e.g. all p_mw timeseries of all loads in a grid.

        The element_index for each timeseries will be set to the value that is given
        by the column name of its DataFrame column.


        Parameters
        ----------
        new_ts_content : pandas.DataFrame
            A DataFrame of timeseries with the timestamps as index.
        document_ids : list
            Contains the ids of the documents to be updated in the same order as they
            are in the columns of **new_ts_content**.
        project : str
            Name of the database that the orignial timeseries is in.
        collection_name : str
            Name of the collection that the orignial timeseries is in.


        Returns
        -------
        None
        """
        if project_id:
            self.set_active_project_by_id(project_id)
        if self.collection_is_timeseries(collection_name, project_id, global_database):
            msg = "Not implemented yet for timeseries collections"
            raise NotImplementedError(msg)
        documents = []
        for i in range(len(new_ts_content.columns)):
            col = new_ts_content.columns[i]
            document = {}
            document["timeseries_data"] = {"$each": convert_timeseries_to_subdocuments(new_ts_content[col])}
            documents.append(document)
        self.bulk_update_in_db(
            documents,
            document_ids,
            project_id=project_id,
            collection_name="timeseries",
            global_database=global_database,
        )

        # logger.debug(f"{len(documents)} documents added to database")

    def get_timeseries_from_db(
        self,
        filter_document: dict | None = None,
        timestamp_range=None,
        ts_format: str = "timestamp_value",
        compressed_ts_data: bool = False,
        global_database: bool = False,
        collection_name: str = "timeseries",
        include_metadata: bool = False,
        project_id: ProjectID | None = None,
        **kwargs,
    ):
        """
        Retrieve a single timeseries from a MongoDB database that matches the provided metadata filter_document.

        Additionally, arbitrary filter kwargs can be provided.

        The timeseries in the database is represented by a dict, that contains all
        metadata on the first level. The timeseries itself is returned as a
        pandas Series. With include_metadata = False only the timeseries itself
        is returned. With include_metadata = True, the whole document is
        returned. In this case, the timeseries is stored at "timeseries_data".

        If only a subset of timesteps is required, a tuple containing the first
        and last timestamp of the desired timestep range can be passed to the function.

        Parameters
        ----------
        filter_document : dict
            dictionary, containing all key value pairs the documents in the database
            shall be filtered for.
        project : str
            Name of the database.
        collection_name : str
            Name of the collection that shall be queried.
        netname : TYPE, optional
            DESCRIPTION. The default is None.
        element_index : int (could also be str, but int is recommended), optional
            The index of the element the timeseries belongs to. Is only added to the
            document if any value is specified. The default is None.
        timestamp_range : tuple, optional
            tuple, containing the first and last timestamp of the desired timestep
            range The default is None.
        include_metadata : bool
            If True, the whole document is returned. If False only the
            timeseries itself.
        **kwargs :
            Any additional metadata that shall be added to the filter.

        Returns
        -------
        timeseries : pandas.Series
            DESCRIPTION.

        """
        if filter_document is None:
            filter_document = {}
        if project_id:
            self.set_active_project_by_id(project_id)
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("read")
            db = self._get_project_database()
        if self.collection_is_timeseries(collection_name, project_id, global_database):
            metadata = get_metadata_for_timeseries_collections(db, **kwargs)
            pipeline = []
            pipeline.append({"$match": {"metadata._id": metadata["_id"]}})
            if timestamp_range is not None:
                pipeline.append({"$match": {"timestamp": {"$gte": timestamp_range[0], "$lte": timestamp_range[1]}}})
            pipeline.append({"$project": {"_id": 0, "metadata": 0}})
            timeseries = db[collection_name].aggregate_pandas_all(pipeline)
            if len(timeseries) == 0:
                msg = "no documents matching the provided filter found"
                raise PandaHubError(msg, 404)
            timeseries = timeseries.set_index("timestamp")
            if include_metadata:
                msg = "Not implemented yet for timeseries collections"
                raise NotImplementedError(msg)
            if len(timeseries.columns) == 1:
                return timeseries[timeseries.columns[0]]
            return timeseries
        filter_document = {**filter_document, **kwargs}
        pipeline = [{"$match": filter_document}]
        if not compressed_ts_data:
            if ts_format == "timestamp_value":
                if timestamp_range:
                    pipeline.append(
                        {
                            "$project": {
                                "timeseries_data": {
                                    "$filter": {
                                        "input": "$timeseries_data",
                                        "as": "timeseries_data",
                                        "cond": {
                                            "$and": [
                                                {
                                                    "$gte": [
                                                        "$$timeseries_data.timestamp",
                                                        timestamp_range[0],
                                                    ]
                                                },
                                                {
                                                    "$lte": [
                                                        "$$timeseries_data.timestamp",
                                                        timestamp_range[1],
                                                    ]
                                                },
                                            ]
                                        },
                                    }
                                }
                            }
                        }
                    )
                pipeline.append(
                    {
                        "$addFields": {
                            "timestamps": "$timeseries_data.timestamp",
                            "values": "$timeseries_data.value",
                        }
                    }
                )
                if include_metadata:
                    pipeline.append({"$project": {"timeseries_data": 0}})
                else:
                    pipeline.append({"$project": {"timestamps": 1, "values": 1, "_id": 0}})
            elif ts_format == "array":
                if not include_metadata:
                    pipeline.append({"$project": {"timeseries_data": 1}})
        elif not include_metadata:
            pipeline.append({"$project": {"timeseries_data": 1, "num_timestamps": 1}})
        data = db[collection_name].aggregate(pipeline).to_list()
        if len(data) == 0:
            msg = "no documents matching the provided filter found"
            raise PandaHubError(msg, 404)
        if len(data) > 1:
            msg = "multiple documents matching the provided filter found"
            raise PandaHubError(msg)
        data = data[0]
        if compressed_ts_data:
            timeseries_data = decompress_timeseries_data(
                data["timeseries_data"], ts_format, num_timestamps=data["num_timestamps"]
            )
        elif ts_format == "timestamp_value":
            timeseries_data = pd.Series(data["values"], index=data["timestamps"], dtype="float64")
        elif ts_format == "array":
            timeseries_data = data["timeseries_data"]
        if include_metadata:
            data["timeseries_data"] = timeseries_data
            del data["timestamps"]
            del data["values"]
            return data
        return timeseries_data

    def get_timeseries_metadata(
        self,
        filter_document: dict,
        collection_name: str = "timeseries",
        global_database: bool = False,
        project_id: ProjectID | None = None,
        timestamp_range=None,
    ) -> pd.DataFrame:
        """Return a DataFrame containing all metadata matching the provided filter.

        A filter document has to be provided in form of a dictionary, containing
        all key value pairs the documents in the database shall be filtered for.
        It is possible to filter for multiple values at once, by passing them
        as lists (e.g. {"element_index": [0,1,2]})

        Parameters
        ----------
        filter_document : dict
            dictionary, containingall key value pairs the documents in the database
            shall be filtered for.
        project : str
            Name of the database.
        collection_name : str
            Name of the collection that shall be queried.

        Returns
        -------
        metadata : pandas.DataFrame
            DataFrame, containing all metadata matching the provided filter.

        """
        if project_id:
            self.set_active_project_by_id(project_id)
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("read")
            db = self._get_project_database()
        if self.collection_is_timeseries(collection_name, project_id, global_database):
            metadata_collection_name = collection_name + "_metadata"
            # if there is no metadata collection yet, compile the metadata for all timeseries
            if metadata_collection_name not in db.list_collection_names():
                metadata = self.get_timeseries_metadata_from_timeseries_collection(
                    filter_document={}, collection_name=collection_name
                )
                if len(metadata) > 0:
                    db[metadata_collection_name].insert_many(metadata)
            metadata = self.get_timeseries_metadata_from_metadata_collection(
                filter_document, metadata_collection_name, timestamp_range
            )
        else:
            match_filter = []
            pipeline = []
            for key, filter_value in filter_document.items():
                if key == "timestamp_range":
                    continue
                if isinstance(filter_value, list) and key not in ["$or", "$and"]:
                    match_filter.append({key: {"$in": filter_value}})
                else:
                    match_filter.append({key: filter_value})
            if match_filter:
                pipeline.append({"$match": {"$and": match_filter}})
            projection = {"$project": {"timeseries_data": 0}}
            pipeline.append(projection)
            metadata = db[collection_name].aggregate(pipeline).to_list()
        df_metadata = pd.DataFrame(metadata)
        if len(df_metadata):
            df_metadata = df_metadata.set_index("_id")
        if "return_id" in df_metadata:
            del df_metadata["return_id"]
        return df_metadata

    def get_timeseries_metadata_from_metadata_collection(
        self, filter_document: dict, metadata_collection_name: str, timestamp_range=None
    ) -> list[dict]:
        """Query the dedicated metadata collection and return matching metadata dicts."""
        db = self._get_project_database()
        if timestamp_range is not None:
            filter_document["first_timestamp"] = {"$lte": timestamp_range[1]}
            filter_document["last_timestamp"] = {"$gte": timestamp_range[0]}
        return db[metadata_collection_name].find(filter_document).to_list()

    def get_timeseries_metadata_from_timeseries_collection(
        self, filter_document: dict, collection_name: str, timestamp_range=None
    ) -> list[dict]:
        """Compile metadata by aggregating directly over the timeseries collection."""
        db = self._get_project_database()
        pipeline = []
        if len(filter_document) > 0:
            document_filter = {"metadata." + key: value for key, value in filter_document.items()}
            pipeline.append({"$match": document_filter})
        else:
            document_filter = {}
        if timestamp_range is not None:
            document_filter["timestamp"] = {
                "$gte": timestamp_range[0],
                "$lte": timestamp_range[1],
            }
        document = db[collection_name].find_one(document_filter, projection={"timestamp": 0, "_id": 0})
        if document is None:
            return []
        value_fields = [f"${field}" for field in document if field != "metadata"]
        group_dict = {
            "_id": "$metadata._id",
            "max_value": {"$max": {"$max": value_fields}},
            "min_value": {"$min": {"$min": value_fields}},
            "first_timestamp": {"$min": "$timestamp"},
            "last_timestamp": {"$max": "$timestamp"},
        }
        metadata_fields = {
            metadata_field: {"$first": f"$metadata.{metadata_field}"}
            for metadata_field in document["metadata"]
            if metadata_field != "_id"
        }
        group_dict.update(metadata_fields)
        pipeline.append({"$group": group_dict})
        return db[collection_name].aggregate(pipeline).to_list()

    def add_metadata(
        self,
        filter_document: dict,
        add_meta: dict,
        global_database: bool = False,
        collection_name: str = "timeseries",
    ) -> dict:
        """Merge additional metadata into an existing timeseries document."""
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("write")
            db = self._get_project_database()

        # get metada before change
        meta_before = self.get_timeseries_metadata(
            filter_document,
            global_database=global_database,
            collection_name=collection_name,
        )
        # add the new information to the metadata dict of the existing timeseries
        if len(meta_before) > 1:  # TODO: is this the desired behaviour? Needs to specified
            raise PandaHubError
        meta_copy = {**meta_before.iloc[0].to_dict(), **add_meta}
        # write new metadata to mongo db
        db[collection_name].replace_one({"_id": meta_before.index[0]}, meta_copy, upsert=True)
        return meta_copy

    def multi_get_timeseries_from_db(
        self,
        filter_document: dict | None = None,
        timestamp_range=None,
        exclude_timestamp_range=None,
        include_metadata: bool = False,
        ts_format: str = "timestamp_value",
        compressed_ts_data: bool = False,
        global_database: bool = False,
        collection_name: str = "timeseries",
        project_id: ProjectID | None = None,
        **kwargs,
    ):
        """Return multiple timeseries matching the filter as a list or wide DataFrame."""
        if filter_document is None:
            filter_document = {}
        if project_id:
            self.set_active_project_by_id(project_id)
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("read")
            db = self._get_project_database()
        if self.collection_is_timeseries(collection_name, project_id, global_database):
            pipeline = []
            if timestamp_range is not None:
                pipeline.append(
                    {
                        "$match": {
                            "timestamp": {
                                "$gte": timestamp_range[0],
                                "$lte": timestamp_range[1],
                            }
                        }
                    }
                )
            if exclude_timestamp_range is not None:
                pipeline.append(
                    {
                        "$match": {
                            "timestamp": {
                                "$gte": exclude_timestamp_range[0],
                                "$lte": exclude_timestamp_range[1],
                            }
                        }
                    }
                )
            if filter_document is not None:
                document_filter = {"metadata." + key: value for key, value in filter_document.items()}
                pipeline.append({"$match": document_filter})

            pipeline.append({"$addFields": {"_id": "$metadata._id"}})
            pipeline.append({"$project": {"metadata": 0}})
            timeseries = []
            ts_all = db[collection_name].aggregate_pandas_all(pipeline)
            if len(ts_all) == 0:
                return timeseries
            for _id, ts in ts_all.groupby("_id"):
                ts_indexed = ts.set_index("timestamp")
                value_columns = list(set(ts_indexed.columns) - {"timestamp", "_id"})
                value_columns.sort()
                for col in value_columns:
                    timeseries_dict = {"timeseries_data": ts_indexed[col]}
                    if include_metadata:
                        metadata = db[f"{collection_name}_metadata"].find_one({"_id": _id})
                        if metadata is not None:
                            timeseries_dict.update(metadata)
                        if len(value_columns) > 1:
                            timeseries_dict["name"] = f"{timeseries_dict['name']}, {col}"
                    timeseries.append(timeseries_dict)
            return timeseries

        filter_document = {**filter_document, **kwargs}
        match_filter = []
        for key in filter_document:
            filter_value = filter_document[key]
            if isinstance(filter_value, list):
                match_filter.append({key: {"$in": filter_value}})
            else:
                match_filter.append({key: filter_value})

        pipeline = [{"$match": {"$and": match_filter}}] if match_filter else []
        if timestamp_range:
            projection = {
                "timeseries_data": {
                    "$filter": {
                        "input": "$timeseries_data",
                        "as": "timeseries_data",
                        "cond": {
                            "$and": [
                                {
                                    "$gte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[0],
                                    ]
                                },
                                {
                                    "$lte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[1],
                                    ]
                                },
                            ]
                        },
                    }
                }
            }
            pipeline.append({"$project": projection})
        if exclude_timestamp_range:
            projection = {
                "timeseries_data": {
                    "$filter": {
                        "input": "$timeseries_data",
                        "as": "timeseries_data",
                        "cond": {
                            "$or": [
                                {
                                    "$lte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[0],
                                    ]
                                },
                                {
                                    "$gte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[1],
                                    ]
                                },
                            ]
                        },
                    }
                }
            }
            pipeline.append({"$project": projection})
        if not include_metadata:
            if compressed_ts_data:
                pipeline.append({"$project": {"timeseries_data": 1, "num_timestamps": 1}})
            else:
                pipeline.append({"$project": {"timeseries_data": 1}})

        timeseries = []
        for ts in db[collection_name].aggregate(pipeline):
            if len(ts["timeseries_data"]) == 0:
                continue
            data = ts["timeseries_data"]
            if compressed_ts_data:
                timeseries_data = decompress_timeseries_data(data, ts_format, ts["num_timestamps"])
                ts["timeseries_data"] = timeseries_data
            elif ts_format == "timestamp_value":
                timeseries_data = pd.DataFrame(ts["timeseries_data"])
                timeseries_data = timeseries_data.set_index("timestamp")
                timeseries_data.index.name = None
                ts["timeseries_data"] = timeseries_data.value
            if include_metadata:
                timeseries.append(ts)
                if exclude_timestamp_range is not None or timestamp_range is not None:
                    # TODO: Second query to get the metadata, since metadata is not returned if a projection on the subfield is used
                    metadata = db[collection_name].find_one({"_id": ts["_id"]}, projection={"timeseries_data": 0})
                    ts.update(metadata)
            elif ts_format == "timestamp_value":
                timeseries.append(ts["timeseries_data"].values)
            elif ts_format == "array":
                timeseries.append(ts["timeseries_data"])
        if include_metadata:
            return timeseries
        if ts_format == "timestamp_value":
            return pd.DataFrame(np.array(timeseries).T, index=timeseries_data.index)
        return pd.DataFrame(np.array(timeseries).T)

    def bulk_get_timeseries_from_db(
        self,
        filter_document: dict | None = None,
        timestamp_range=None,
        exclude_timestamp_range=None,
        additional_columns=None,
        pivot_by_column=None,
        global_database: bool = False,
        collection_name="timeseries",
        project_id: ProjectID | None = None,
        **kwargs,
    ):
        """Retrieve multiple timeseries at once from a MongoDB database, filtered by their metadata.

        A filter document has to be provided in form of a dictionary, containing
        all key value pairs the documents in the database shall be filtered for.
        It is possible to filter for multiple values at once, by passing them
        as lists (e.g. {"element_index": [0,1,2]})

        By default, the data is returned as a long-form DataFrame with the
        timestamps as an index and the values as the only columns.

        Additional columns that shall be added to the DataFrame can be provided
        as a list.

        Optionally, the data can also be returned as a wide-form DataFrame, by
        passing a column name the DataFrame shall be pivoted (aggregated) by.

        For some examples how to use this function also see the pandapower Pro
        tutorial "timeseries_in_mongodb"


        Parameters
        ----------
        filter_document : dict
            dictionary, containingall key value pairs the documents in the database
            shall be filtered for.
        project : str
            Name of the database.
        collection_name : str
            Name of the collection that shall be queried.
        additional_columns : list, optional
            List of column names, that shall be added to the returned DataFrame.
            The default is None.
        pivot_by_column : str, optional
            Name of the column, the DataFrame shall be pivoted (aggregated) by.
            The default is None.

        Returns
        -------
        timeseries : pandas.DataFrame
            DataFrame, containing all timeseries that match the provided
            filter_document.

        """
        if filter_document is None:
            filter_document = {}
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("read")
            db = self._get_project_database()

        if self.collection_is_timeseries(collection_name, project_id, global_database):
            document_filter = {"metadata." + key: value for key, value in filter_document.items()}
            if timestamp_range is not None and exclude_timestamp_range is not None:
                msg = "timestamp_range and exclude_timestamp_range cannot be used at the same time with timeseries collections"
                raise NotImplementedError(msg)
            if timestamp_range is not None:
                document_filter["timestamp"] = {
                    "$gte": timestamp_range[0],
                    "$lte": timestamp_range[1],
                }
            if exclude_timestamp_range is not None:
                document_filter["timestamp"] = {
                    "$lte": exclude_timestamp_range[0],
                    "$gte": exclude_timestamp_range[1],
                }
            timeseries = {d["timestamp"]: d["value"] for d in db[collection_name].find(document_filter)}
            return pd.Series(timeseries)

        filter_document = {**filter_document, **kwargs}
        match_filter = []
        for key in filter_document:
            filter_value = filter_document[key]
            if isinstance(filter_value, list):
                match_filter.append({key: {"$in": filter_value}})
            else:
                match_filter.append({key: filter_value})

        pipeline = [{"$match": {"$and": match_filter}}]
        custom_projection = {"_id": 0}
        if additional_columns:
            for column in additional_columns:
                custom_projection[column] = 1
        if pivot_by_column:
            custom_projection[pivot_by_column] = 1
        if timestamp_range:
            projection = {
                "timeseries_data": {
                    "$filter": {
                        "input": "$timeseries_data",
                        "as": "timeseries_data",
                        "cond": {
                            "$and": [
                                {
                                    "$gte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[0],
                                    ]
                                },
                                {
                                    "$lte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[1],
                                    ]
                                },
                            ]
                        },
                    }
                }
            }
            projection = {**projection, **custom_projection}
            pipeline.append({"$project": projection})
        if exclude_timestamp_range:
            projection = {
                "timeseries_data": {
                    "$filter": {
                        "input": "$timeseries_data",
                        "as": "timeseries_data",
                        "cond": {
                            "$or": [
                                {
                                    "$lte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[0],
                                    ]
                                },
                                {
                                    "$gte": [
                                        "$$timeseries_data.timestamp",
                                        timestamp_range[1],
                                    ]
                                },
                            ]
                        },
                    }
                }
            }
            projection = {**projection, **custom_projection}
            pipeline.append({"$project": projection})
        pipeline.append({"$unwind": "$timeseries_data"})
        projection = {
            "value": "$timeseries_data.value",
            "timestamp": "$timeseries_data.timestamp",
        }
        projection = {**projection, **custom_projection}
        pipeline.append({"$project": projection})
        timeseries = pd.DataFrame(db[collection_name].aggregate(pipeline))
        if len(timeseries) == 0:
            logger.warning("No timeseries found matching the provided filter")
            return timeseries
        timeseries.index = timeseries["timestamp"]
        columns = list(timeseries.columns)
        columns.remove("timestamp")
        timeseries = timeseries[columns]
        if pivot_by_column:
            timeseries = timeseries.pivot(columns=pivot_by_column, values="value")  # noqa: PD010
        return timeseries

    def delete_timeseries_from_db(
        self,
        element_type,
        data_type,
        netname=None,
        element_index=None,
        collection_name="timeseries",
        global_database: bool = False,
        **kwargs,
    ):
        """
        Delete a single timeseries that matches the provided metadata from a MongoDB database.

        The element_type and data_type of the timeseries are required, netname and element_index are optional.
        Additionally, arbitrary kwargs can be used.

        Parameters
        ----------
        element_type : str
            Kind of element the timeseries belongs to (load/sgen).
        data_type : str
            Type and unit the timeseries values' are given in. The recommended format
            is <type>_<unit> (e.g. p_mw).
        project : str
            Name of the database.
        collection_name : str
            Name of the collection that shall be queried.
        netname : TYPE, optional
            DESCRIPTION. The default is None.
        element_index : int (could also be str, but int is recommended), optional
            The index of the element the timeseries belongs to. Is only added to the
            document if any value is specified. The default is None.
        timestamp_range : tuple, optional
            tuple, containing the first and last timestamp of the desired timestep
            range The default is None.
        **kwargs :
            Any additional metadata that shall be added to the filter.

        Returns
        -------
        Success : Bool
            DESCRIPTION.

        """
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("write")
            db = self._get_project_database()
        if self.collection_is_timeseries(collection_name):
            metadata = get_metadata_for_timeseries_collections(db, data_type, **kwargs)
            return self.delete_timeseries_from_db_by_id(metadata["_id"], collection_name)
        filter_document = {"element_type": element_type, "data_type": data_type}
        if netname is not None:
            filter_document["netname"] = netname
        if element_index is not None:
            filter_document["element_index"] = element_index
        filter_document = {**filter_document, **kwargs}
        return db[collection_name].delete_one(filter_document)

    def delete_timeseries_from_db_by_id(
        self,
        _id,
        collection_name="timeseries",
        global_database: bool = False,
    ):
        """
        Delete a single timeseries document by its id from a MongoDB database.

        Parameters
        ----------
        collection_name : str
            Name of the collection that shall be queried.
        global_database: bool

        Returns
        -------
        Success : Delete Result

        """
        if global_database:
            db = self._get_global_database()
        else:
            self.check_permission("write")
            db = self._get_project_database()
        if self.collection_is_timeseries(collection_name):
            db[f"{collection_name}_metadata"].delete_many({"_id": _id})
            return db[collection_name].delete_many({"metadata._id": _id})
        return db[collection_name].delete_one({"_id": _id})

    def bulk_del_timeseries_from_db(self, filter_document: dict, collection_name: str = "timeseries"):
        """Delete multiple timeseries at once from a MongoDB database, filtered by their metadata.

        A filter document has to be provided in form of a dictionary, containing
        all key value pairs the documents in the database shall be filtered for.
        It is possible to filter for multiple values at once, by passing them
        as lists (e.g. {"element_index": [0,1,2]})

        Parameters
        ----------
        filter_document : dict
            dictionary, containingall key value pairs the documents in the database
            shall be filtered for.
        project : str
            Name of the database.
        collection_name : str
            Name of the collection that shall be queried.

        Returns
        -------
        timeseries : pandas.DataFrame
            DataFrame, containing all timeseries that match the provided
            filter_document.

        """
        self.check_permission("write")
        db = self._get_project_database()
        if self.collection_is_timeseries(collection_name):
            meta_filter = {"metadata." + key: value for key, value in filter_document.items()}
            db[f"{collection_name}_metadata"].delete_many(filter_document)
            return db[collection_name].delete_many(meta_filter)
        db = self._get_project_database()
        match_filter = {}
        for key, filter_value in filter_document.items():
            if key == "timestamp_range":
                continue
            if isinstance(filter_value, list):
                match_filter[key] = {"$in": filter_value}
            else:
                match_filter[key] = filter_value
        return db[collection_name].delete_many(match_filter)

    def create_timeseries_collection(self, collection_name: str, overwrite: bool = False, project_id: ProjectID | None = None) -> None:
        """Create a MongoDB timeseries collection with appropriate time/meta field configuration."""
        db = self._get_project_database() if project_id is None else self.mongo_client[str(project_id)]
        collection_exists = collection_name in db.list_collection_names()
        if collection_exists:
            if overwrite:
                db.drop_collection(collection_name)
            else:
                logger.info("Collection already exists, skipping")
                return
        db.create_collection(
            collection_name,
            timeseries={
                "timeField": "timestamp",
                "metaField": "metadata",
                "granularity": "minutes",
            },
        )
        db[collection_name].create_index({"metadata._id": 1})

    def collection_is_timeseries(
        self,
        collection_name: str,
        project_id: ProjectID | None = None,
        global_database: bool = False,
    ) -> bool:
        """Return True if the named collection is a MongoDB timeseries collection."""
        db = self._get_project_or_global_db(project_id, global_database)
        collections = db.list_collections(filter={"name": collection_name}).to_list()
        return len(collections) == 1 and collections[0]["type"] == "timeseries"

    def _get_project_or_global_db(self, project_id: ProjectID | None = None, global_database: bool = False) -> Database:
        if project_id:
            self.set_active_project_by_id(project_id)
        if global_database:
            return self._get_global_database()
        return self._get_project_database()

    #### deprecated functions

    def create_element_in_db(
        self,
        net: int | str,
        element: str,
        element_index: int,
        data: dict,
        variant=None,
        project_id: ProjectID | None = None,
    ) -> dict:
        """Raise a DeprecationWarning; use create_element instead."""
        warnings.warn("ph.create_element_in_db was renamed - use ph.create_element instead!", stacklevel=2)
        return self.create_element(
            net_id=net,
            element_type=element,
            element_index=element_index,
            element_data=data,
            variant=variant,
            project_id=project_id,
        )

    def create_elements_in_db(
        self,
        net: int | str,
        element_type: str,
        elements_data: list[dict],
        project_id: str | None = None,
        variant: int | None = None,
    ) -> list[dict]:
        """Raise a DeprecationWarning; use create_elements instead (note: changed argument order)."""
        warnings.warn(
            "ph.create_elements_in_db was renamed - use ph.create_elements instead! Watch out for changed order of project_id and variant args",
            stacklevel=2,
        )
        return self.create_elements(
            net_id=net,
            element_type=element_type,
            elements_data=elements_data,
            variant=variant,
            project_id=project_id,
        )

    def delete_net_element(self, net, element, element_index, variant=None, project_id: ProjectID | None = None) -> dict:
        """Raise a DeprecationWarning; use delete_element instead."""
        warnings.warn("ph.delete_net_element was renamed - use ph.delete_element instead!", stacklevel=2)
        return self.delete_element(
            net_id=net,
            element_type=element,
            element_index=element_index,
            variant=variant,
            project_id=project_id,
        )

    def get_net_from_db(self, *args: Any, **kwargs: Any) -> PandaNet | None:
        """Raise a DeprecationWarning; use get_network_by_name instead."""
        msg = (
            "Getting a network by name can be ambiguous and will throw an error if more than one Network with the "
            "given name exists. Preferably, switch to get_network() and pass the network id. "
            "If you want to continue to retrieve a network by its name, switch to get_network_by_name(). "
            "get_net_from_db() will be removed in future versions."
        )
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        return self.get_network_by_name(*args, **kwargs)

    def get_net_from_db_by_id(self, *args: Any, **kwargs: Any) -> PandaNet:
        """Raise a DeprecationWarning; use get_network instead."""
        msg = "get_net_from_db_by_id() has been renamed - use get_network() as drop-in replacement. This function will be removed in future versions."
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        return self.get_network(*args, **kwargs)

    def get_subnet_from_db(self, *args: Any, **kwargs: Any) -> PandaNet | (tuple[PandaNet, list] | None):
        """Raise a DeprecationWarning; use get_subnet_by_name instead."""
        msg = (
            "Getting a network by name can be ambiguous and will throw an error if more than one Network with the "
            "given name exists. Preferably, switch to get_subnet() and pass the network id. "
            "If you want to continue to retrieve a subnet by its name, switch to get_subnet_by_name(). "
            "get_subnet_from_db() will be removed in future versions."
        )
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        return self.get_subnet_by_name(*args, **kwargs)

    def get_subnet_from_db_by_id(self, *args: Any, **kwargs: Any) -> PandaNet | (tuple[PandaNet, list]):
        """Raise a DeprecationWarning; use get_subnet instead."""
        msg = "get_subnet_from_db_by_id() has been renamed - use get_subnet() as drop-in replacement. This function will be removed in future versions."
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        return self.get_subnet(*args, **kwargs)

    def delete_net_from_db(self, name: str) -> None:
        """Raise a DeprecationWarning; use delete_network_by_name instead."""
        msg = (
            "Deleting a network by name can be ambiguous and will throw an error if more than one Network with the "
            "given name exists. Preferably, switch to delete_network() and pass the network id. "
            "If you want to continue to delete a net by its name, switch to delete_network_by_name(). "
            "delete_net_from_db() will be removed in future versions."
        )
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        return self.delete_network_by_name(name)

    def _get_net_collections(self, db, with_areas: bool = True) -> list[str]:
        """Raise a DeprecationWarning; use get_net_collections instead."""
        msg = "_get_net_collections() has been made public - use get_net_collections() as drop-in replacement. This function will be removed in future versions."
        warnings.warn(msg, DeprecationWarning, stacklevel=2)
        return self.get_net_collections(db, with_areas)


def node_switch_filter(switch: SwitchSchema, node_filter: dict) -> dict:
    """Return a MongoDB filter restricting ``node_filter`` to switches between two nodes.

    Only for them ``element`` is a node index; for switches at a branch end it is a
    branch index, which must not be matched against node indices.

    Parameters
    ----------
    switch : SwitchSchema
        Switch schema of the sector.
    node_filter : dict
        Filter of the switches by their node columns.

    Returns
    -------
    dict
        ``node_filter`` and the node-to-node type.
    """
    return {"$and": [{switch.type_column: switch.node_type}, node_filter]}


def branch_switch_filter(switch: SwitchSchema, net: PandaNet) -> dict | None:
    """Return a MongoDB filter matching the switches at the ends of the branches in ``net``.

    Parameters
    ----------
    switch : SwitchSchema
        Switch schema of the sector.
    net : PandaNet
        Network with the loaded branches.

    Returns
    -------
    dict | None
        The filter, or None if ``net`` has none of the branch tables.
    """
    conditions = [
        {switch.type_column: switch_type, switch.element_column: {"$in": net[table].index.tolist()}}
        for switch_type, table in switch.branch_types.items()
        if table in net
    ]
    return {"$or": conditions} if conditions else None


def get_nodes_from_switches(switch: SwitchSchema, net: PandaNet, _table: str, _node_cols: Iterable[str]) -> list:
    """Return the nodes of the loaded switches: their node and the other node of node-to-node switches.

    Parameters
    ----------
    switch : SwitchSchema
        Switch schema of the sector.
    net : PandaNet
        Network with the loaded switches.
    _table, _node_cols
        Unused, for the signature of the node getters of ``get_subnet``.

    Returns
    -------
    list
        Node indices of the switches and of the other end of node-to-node switches.
    """
    if switch.table not in net or net[switch.table].empty:
        return [[], []]
    switches = net[switch.table]
    node_to_node = switches[switch.type_column] == switch.node_type
    return [switches[switch.node_column].to_numpy(), switches.loc[node_to_node, switch.element_column].to_numpy()]


def _topology_needs(topology: TopologySchema) -> dict[str, Columns]:
    """Return the columns a load reads to know the topology, per table: node columns and the switch type.

    Parameters
    ----------
    topology : TopologySchema
        Topology of the network.

    Returns
    -------
    dict[str, Columns]
        ``include`` of ``_topology_columns`` per table that has some.
    """
    needs = {}
    for table in topology.tables | ({topology.switch.table} if topology.switch is not None else set()):
        columns = _topology_columns(topology, table)
        if columns:
            needs[table] = include(*columns)
    return needs


def _topology_columns(topology: TopologySchema, table: str) -> tuple[str, ...]:
    """Return the columns of a table that make up the topology: node columns and the switch type.

    Parameters
    ----------
    topology : TopologySchema
        Topology of the network.
    table : str
        Table name.

    Returns
    -------
    tuple[str, ...]
        The table's node columns, plus the type column for the switch table.
    """
    columns = topology.node_columns(table)
    if topology.switch is not None and table == topology.switch.table:
        columns = (*columns, topology.switch.type_column)
    return columns


def keep_switches_with_branch(net: PandaNet, switch: SwitchSchema) -> None:
    """Drop the switches at a branch end whose branch is not in ``net``.

    Such a switch connects nothing. The node-filtered ``get_subnet`` path never loads
    one (switches at a branch end are loaded by their branch); full-net mode loads
    all switches and applies the same rule afterwards.

    Parameters
    ----------
    net : PandaNet
        Network with the loaded branches and switches, changed in place.
    switch : SwitchSchema
        Switch schema of the sector.
    """
    if switch.table not in net or net[switch.table].empty:
        return
    switches = net[switch.table]
    dangling = pd.Series(data=False, index=switches.index)
    for switch_type, table in switch.branch_types.items():
        branch_index = net[table].index if table in net else []
        dangling |= (switches[switch.type_column] == switch_type) & ~switches[switch.element_column].isin(branch_index)
    net[switch.table] = switches[~dangling]


def switch_filter(bus_filter: dict) -> dict:
    """Return a MongoDB filter that restricts bus switches to the given bus filter.

    Deprecated: use ``node_switch_filter(POWER_TOPOLOGY.switch, bus_filter)``.
    """
    warnings.warn(
        "switch_filter is deprecated, use node_switch_filter(POWER_TOPOLOGY.switch, ...)",
        DeprecationWarning,
        stacklevel=2,
    )
    return node_switch_filter(POWER_TOPOLOGY.switch, bus_filter)


def filter_switch_for_element(net) -> dict:
    """Return a MongoDB filter that matches switches connected to lines/trafos present in net.

    Deprecated: use ``branch_switch_filter(POWER_TOPOLOGY.switch, net)``.
    """
    warnings.warn(
        "filter_switch_for_element is deprecated, use branch_switch_filter(POWER_TOPOLOGY.switch, ...)",
        DeprecationWarning,
        stacklevel=2,
    )
    return branch_switch_filter(POWER_TOPOLOGY.switch, net)


def _positional_options(function: str, names: tuple[str, ...], args: tuple) -> dict:
    """Map options passed positionally after the network name to keyword arguments.

    Parameters
    ----------
    function : str
        Name of the calling function, for the warning.
    names : tuple[str, ...]
        Option names in the old positional order.
    args : tuple
        Options passed positionally.

    Returns
    -------
    dict
        The options by name; empty if none were passed positionally.

    Raises
    ------
    TypeError
        If more options were passed than the old signature had.
    """
    if not args:
        return {}
    if len(args) > len(names):
        msg = f"{function}() takes at most {len(names)} options after the name, {len(args)} were given"
        raise TypeError(msg)
    warnings.warn(
        f"{function}(): passing options positionally is deprecated, pass them as keyword arguments",
        DeprecationWarning,
        stacklevel=3,
    )
    return dict(zip(names, args, strict=False))


def _check_load_spec_options(load_spec: LoadSpec | None, include_results: bool, only_tables: object) -> None:
    """Raise if ``load_spec`` is combined with the options it replaces.

    Parameters
    ----------
    load_spec : LoadSpec | None
        Load spec, if given.
    include_results : bool
        ``include_results`` option; only its default (True) is allowed with a spec.
    only_tables : object
        ``only_tables`` option; must be None with a spec.

    Raises
    ------
    ValueError
        If a spec and ``include_results=False`` or ``only_tables`` are given.
    """
    if load_spec is not None and (not include_results or only_tables is not None):
        msg = "pass either load_spec or include_results / only_tables, not both"
        raise ValueError(msg)


def _merge_queries(base: dict, extra: dict | None) -> dict:
    """Combine two MongoDB queries without modifying them.

    Parameters
    ----------
    base : dict
        Query, e.g. the network and variant filter.
    extra : dict | None
        Additional query; its keys override those of ``base``.

    Returns
    -------
    dict
        Combined query. If both contain ``$or``, both conditions are kept in an
        ``$and`` instead of one overriding the other.
    """
    if extra is None:
        return dict(base)
    if "$or" in base and "$or" in extra:
        base = dict(base)
        extra = dict(extra)
        both = {"$and": [{"$or": base.pop("$or")}, {"$or": extra.pop("$or")}]}
        return {**base, **extra, **both}
    return {**base, **extra}


def merge_into_net(net: PandaNet, table: str, df: pd.DataFrame) -> None:
    """Add a loaded table to a network, keeping rows that are already there.

    Parameters
    ----------
    net : PandaNet
        Network the table is added to.
    table : str
        Element name of the table.
    df : pd.DataFrame
        Loaded rows, e.g. from ``PandaHub.load_table``.
    """
    if table not in net or net[table].empty:
        net[table] = df
        return
    new_rows = set(df.index) - set(net[table].index)
    if new_rows:
        net[table] = pd.concat([net[table], df.loc[list(new_rows)]])


# switch tables and the columns get_subnet reads from them besides the node columns
SWITCH_TABLES = ("switch", "valve")
SWITCH_COLUMNS = ("et",)

RESULT_TABLE_SUFFIXES = ("", "_3ph", "_est", "_sc")


def shares_index_with(table_name: str, element: str) -> bool:
    """Return whether a table is indexed like an element table, e.g. ``res_line`` or ``res_bus_3ph``.

    Only exact names match: a prefix test would also match tables of other elements
    with their own index, e.g. ``res_trafo3w`` for ``trafo`` or ``bus_dc`` /
    ``res_bus_dc`` for ``bus``.

    Parameters
    ----------
    table_name : str
        Name of the table, without the ``net_`` collection prefix.
    element : str
        Name of the element table, e.g. ``"line"``.

    Returns
    -------
    bool
        True for ``res_<element>`` with one of the ``RESULT_TABLE_SUFFIXES`` and for
        ``<element>_geodata``.
    """
    return table_name == f"{element}_geodata" or any(
        table_name == f"res_{element}{suffix}" for suffix in RESULT_TABLE_SUFFIXES
    )


def get_nodes_from_element(ntw, element: str, nd_cols) -> list:
    """Return node index lists for the given element table and node columns."""
    if element not in ntw:
        return [[] for _ in nd_cols]
    return [ntw[element][ndc].tolist() for ndc in nd_cols]


def get_nodes_from_switch(ntw, _, _nd_cols) -> list:
    """Return bus and connected-element node lists from the switch table.

    Deprecated: use ``get_nodes_from_switches(POWER_TOPOLOGY.switch, ...)``.
    """
    warnings.warn(
        "get_nodes_from_switch is deprecated, use get_nodes_from_switches(POWER_TOPOLOGY.switch, ...)",
        DeprecationWarning,
        stacklevel=2,
    )
    return get_nodes_from_switches(POWER_TOPOLOGY.switch, ntw, "switch", ())


# pipe components only known from a stored component_list, warned about once
_warned_components: set[ComponentClass] = set()


def _subnet_filter_data(schema: TopologySchema, filtered_elements: set, *, is_power: bool) -> tuple:
    """Return the ``get_subnet`` configuration of a topology.

    Parameters
    ----------
    schema : TopologySchema
        Topology of the network.
    filtered_elements : set
        Tables loaded with their own filter; the topology tables are added to it.
    is_power : bool
        Whether the network is a power network (``impedance`` is skipped).

    Returns
    -------
    tuple
        ``(node_name, branch_tables, branch_node_cols, special_filters,
        get_nodes_func, node_elements)``; the lists are new, callers may extend them.
    """
    branch_tables = list(schema.branches)
    get_nodes_func = dict.fromkeys(branch_tables, get_nodes_from_element)
    special_filters = {}
    filtered_elements |= schema.tables
    if schema.switch is not None:
        special_filters[schema.switch.table] = partial(node_switch_filter, schema.switch)
        get_nodes_func[schema.switch.table] = partial(get_nodes_from_switches, schema.switch)
    if is_power:
        # skipped by the other-tables loop but loaded by no other loop (open: add it as a branch)
        filtered_elements.add("impedance")
    return (
        schema.node,
        branch_tables,
        list(schema.branches.values()),
        special_filters,
        get_nodes_func,
        list(schema.node_elements),
    )


def get_subnet_filter_data_power(filtered_elements) -> tuple:
    """Return the node/branch table configuration for filtering a pandapower subnetwork.

    Deprecated: use ``PandaHub.topology_schema("power")``.
    """
    warnings.warn(
        "get_subnet_filter_data_power is deprecated, use PandaHub.topology_schema", DeprecationWarning, stacklevel=2
    )
    return _subnet_filter_data(POWER_TOPOLOGY, filtered_elements, is_power=True)


def get_subnet_filter_data_pipe(net, filtered_elements, metadata) -> tuple:  # noqa: ARG001 - old signature
    """Return the node/branch table configuration for filtering a pandapipes subnetwork.

    Deprecated: use ``PandaHub.topology_schema(sector)``. Uses the public pandapipes
    components plus those stored in the metadata.
    """
    warnings.warn(
        "get_subnet_filter_data_pipe is deprecated, use PandaHub.topology_schema", DeprecationWarning, stacklevel=2
    )
    stored = []
    value = metadata.get("data", {}).get("component_list")
    if isinstance(value, str):
        value = value.removeprefix("serialized_")
        stored = json.loads(value, cls=io_pp.PPJSONDecoder, registry_class=FromSerializableRegistryPpipe)
    schema = pipe_topology(public_pipe_components()).with_components(stored)
    return _subnet_filter_data(schema, filtered_elements, is_power=False)


if __name__ == "__main__":
    self = PandaHub()
    test_project_name = "test_project"
    self.set_active_project(test_project_name)
    ts = self.multi_get_timeseries_from_db(global_database=True)
    # r = self.create_account(email, password)
    # self.login(email, password)
    # project_exists = self.project_exists(project_name)
    # if project_exists:
    # r = self.delete_project(project_name, i_know_this_action_is_final=True)
    # self.create_project(project_name)

    # r = self.delete_project(project_name, i_know_this_action_is_final=True)

    # print(r.json())
