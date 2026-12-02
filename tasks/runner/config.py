from collections.abc import Callable, Coroutine
import os
from typing import Any

from infrastructure.rabbitmq import config
from shared.action import Action, ActionName, ActionType
from shared.completedresult import CompletedResult
from shared.customtypes import TaskIdValue
from shared.executedefinitionaction import ExecuteDefinitionInput, run_execute_definition_action
from shared.pipeline.actionhandler import ActionData, ActionHandlerFactory
from shared.tasksstore import TasksStore
from shared.utils.parse import parse_dict_field
from shared.validation import format_value_errors

EXECUTE_TASK_ACTION = Action(ActionName("execute_task"), ActionType.SERVICE)
def execute_task_handler(func: Callable[[ActionData[None, TaskIdValue]], Coroutine[Any, Any, CompletedResult | None]]):
    return ActionHandlerFactory(config.run_action, config.action_handler).create_without_config(
        EXECUTE_TASK_ACTION,
        lambda dto_list: parse_dict_field(dto_list[0], "task_id", TaskIdValue.from_value_with_checksum).map_error(lambda err: format_value_errors((err,)))
    )(func)

def execute_definition(data: ActionData[None, ExecuteDefinitionInput]):
    return run_execute_definition_action(config.run_action, data)

STORAGE_ROOT_FOLDER = os.environ['STORAGE_ROOT_FOLDER']

tasks_storage = TasksStore(STORAGE_ROOT_FOLDER)

app = config.create_faststream_app()