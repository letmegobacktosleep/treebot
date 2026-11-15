# import built-in packages
import re
import logging
import asyncio
from datetime import datetime, timedelta
from typing import Any
# import 3rd party packages
import pytz
import discord
from discord.ext import commands, tasks
# import utils & cogs
from utils.constants import DATETIME_STRING_FORMAT
from utils.tree_logs import TreeLogFile, TreeNextWater
from utils.json import BotConfigFile
from utils.send_message import util_fetch_channel, util_send_message_in_channel, util_delete_message, DummyMessage
from utils.treenotification_emojis import button_emojis_from_message

# set up the logger
logger = logging.getLogger(__name__)

# create a class for logging the tree watering
class TreeNotifCog(commands.Cog):
    """
    Sends messages when an action can be done to the tree it is monitoring.
    """
    def __init__(
        self,
        bot: commands.Bot,
        config: BotConfigFile,
        tree_logs: TreeLogFile,
        next_water: TreeNextWater
    ):
        self.bot = bot
        self.config = config
        self.message_mutex = asyncio.Lock()

        self.data_folder = "data"
        self.tree_logs = tree_logs
        self.next_water = next_water
        self.notifications: dict[str, dict[str, Any]] = {}

        self.index_map = {
            "insect":      0,
            "fruit":       1,
            "water":       2,
            "early_water": 2, # same as water
        }

    @commands.Cog.listener()
    async def on_ready(self):
        """
        Runs approximately when the bot has connected to the API.
        Initialises the time when the tree will need watering. 
        """
        # set the initial values for the "next_water"
        guild_ids = [guild.id for guild in self.bot.guilds]
        await self.load_guild_notifications(guild_ids=guild_ids)

    @commands.Cog.listener()
    async def on_guild_join(self, guild):
        """
        Runs whenever a new guild is joined
        """
        # set an initial value for the next water
        await self.load_guild_notifications([guild.id])

    @commands.Cog.listener()
    async def on_raw_message_edit(self, payload):
        """
        Runs whenever a message is edited.
        Grow a Tree bot always edits the message when
        - the tree is watered
        - the buttons change
        """
        try: # get the message from the payload
            message = payload.message
            # message doesn't exist
            if message is None:
                return
        except AttributeError:
            logger.warning("Payload has no message attached.")
            return
        except Exception as e: # pylint: disable=broad-exception-caught
            logger.warning(f"Unknown error when fetching message edit.\n{e}")
            return

        # check the status of the tree, if it is a tree
        await self.check_tree(message=message)

        # restart the notification loop, if it is not running
        if not self.process_water_notification.is_running():
            self.process_water_notification.start()
        # restart the cleanup loop, if it is not running
        if not self.remove_notifications.is_running():
            self.remove_notifications.start()

    async def load_guild_notifications(self, guild_ids: list[int]):
        """
        Assuming no messages have been sent yet, set the notification message ID to None
        """
        for guild_id in guild_ids:
            self.notifications.setdefault(str(guild_id), {})
            for category in self.index_map:
                self.notifications[str(guild_id)].setdefault(category, None)

    async def check_tree(self, message: discord.Message):
        """
        Check if the message is a tree!
        """
        try: # get the edited_at timestamp from the message
            edited_at = message.edited_at
            # edited at doesn't exist somehow
            if edited_at is None:
                return
        except AttributeError:
            logger.warning("Message has no edited_at attribute.")
            return
        except Exception as e: # pylint: disable=broad-exception-caught
            logger.warning(f"Unknown error when fetching edited_at.\n{e}")
            return

        # fetch the general config
        config = await self.config.get_data(message.guild.id, "general")
        # skip if the config is not set up correctly
        if config["channel_id"] is None or config["tree_name"] is None:
            return
        # in the correct channel and with embeds
        if message.channel.id == config["channel_id"] and message.embeds:
            for embed in message.embeds:
                if (
                    hasattr(embed, "title") and 
                    embed.title is not None and
                    config["tree_name"] in embed.title and
                    hasattr(embed, "description") and
                    embed.description is not None and
                    "your tree is" in embed.description.lower()
                ):
                    await self.process_button_notification(message=message)

    async def process_button_notification(self, message: discord.Message):
        """
        sends a notification for insect and fruit catching
        """
        # fetch the guild id
        guild_id = message.guild.id
        if guild_id is None:
            return
        # fetch the buttons
        buttons = await button_emojis_from_message(message=message)
        # fetch the notification config
        config = await self.config.get_data(guild_id, "notification")
        # skip if channel_id is not configured
        if config["channel_id"] is None:
            return
        # check if should send an insect notification
        await self.process_notification(
            config=config,
            guild_id=guild_id,
            category="insect",
            state=self.tree_has_insect(buttons=buttons, guild_id=guild_id)
        )
        # check if should send a fruit notification
        await self.process_notification(
            config=config,
            guild_id=guild_id,
            category="fruit",
            state=self.tree_has_basket(buttons=buttons)
        )

    @tasks.loop(seconds=1)
    async def process_water_notification(self):
        """
        sends a notification for watering
        """
        # iterate through guild IDs
        guild_ids = [guild.id for guild in self.bot.guilds]
        for guild_id in guild_ids:
            # fetch the notification config
            config = await self.config.get_data(guild_id, "notification")
            # skip if channel_id is not configured
            if config["channel_id"] is None:
                continue
            # check if should send a watering notification
            delay = config.get("water_notif_delay", 0)
            water, delayed = await self.tree_needs_watering(
                guild_id=guild_id,
                delay=delay
            )
            for category, state in (
                ("early_water", water),
                ("water", delayed),
            ):
                await self.process_notification(
                    config=config,
                    guild_id=guild_id,
                    category=category,
                    state=state
                )

    async def process_notification(
        self,
        config: dict,
        guild_id: int,
        category: str,
        state: bool
    ) -> None:
        """
        Wrapper
        """
        if state:
            await self.send_notification(
                config=config,
                guild_id=guild_id,
                category=category
            )
        else:
            await self.delete_notification(
                config=config,
                guild_id=guild_id,
                category=category
            )
            if category in ("insect", "fruit"):
                await self.log_button_notification(
                    guild_id=guild_id,
                    category=category
                )
            # small delay to prevent double messages
            await asyncio.sleep(0.5)
            async with self.message_mutex:
                self.notifications[str(guild_id)][category] = None

    @tasks.loop(minutes=30)
    async def remove_notifications(self):
        """
        cleans up messages sent more than half an hour ago in the tree channel
        """

        # iterate through guild IDs
        guild_ids = [guild.id for guild in self.bot.guilds]
        for guild_id in guild_ids:
            # fetch the notification config
            config = await self.config.get_data(guild_id, "notification")
            # get the current time and offset it by an hour # TODO
            cutoff = datetime.now(tz=pytz.utc) - timedelta(hours=config.get("max_notif_age", 1))
            # skip if the channel_id is not set
            channel_id = config["channel_id"]
            if channel_id is None:
                continue
            # fetch the channel
            channel = await util_fetch_channel(
                bot=self.bot,
                channel_id=channel_id
            )
            if channel is None:
                return None
            # fetch message history
            messages = []
            async for message in channel.history(limit=200):
                if (
                    message.author == self.bot.user and
                    message.created_at < cutoff and
                    message.id not in self.notifications[str(guild_id)].values() and
                    config["persistence"] != "never_delete"
                ):
                    messages.append(message)
            # check if the bot has permission to bulk-delete
            can_bulk_delete = False
            try:
                permissions = channel.permissions_for(channel.guild.me)
                can_bulk_delete = permissions.manage_messages
            except Exception: # pylint: disable=broad-exception-caught
                pass
            if can_bulk_delete:
                # bulk delete the messages
                if len(messages) > 0:
                    await channel.delete_messages(messages, reason="Removing dead messages")
                # wait a while to prevent rate limiting
                await asyncio.sleep(10)
            else:
                # delete messages one-by-one
                for message in messages:
                    await util_delete_message(message=message)
                    # wait a while to prevent rate limiting
                    await asyncio.sleep(5)

    async def send_notification(self, config: dict, guild_id: int, category: str):
        """
        get the notification and send the message
        """
        # only send at most one message at a time
        async with self.message_mutex:
            # skip if the message was already sent
            if self.notifications[str(guild_id)][category] is not None:
                return
            # only try to send the message if enabled
            message = None
            if config.get(category, True):
                # fetch the role ID
                role_id = config.get(f"{category}_role_id", None)
                role_str = f"<@&{role_id}>" if role_id else ""
                # fetch the message content and substitute pings and newlines
                content = config["message"]
                content = re.sub(r"(?i)`ping`", role_str, content)
                content = re.sub(r"(?i) ?`newline` ?", "\n", content)
                # figure out which part of the message to use
                index = self.index_map.get(category, 2)
                # alter the message string with the correct index
                content = re.sub(
                    r"`.+?``.+?``.+?`",
                    lambda match, index=index: self.substitute_string(match=match, index=index),
                    content
                )
                # send the message
                message = await util_send_message_in_channel(
                    bot=self.bot,
                    channel_id=config["channel_id"],
                    content=content
                )
            # if the message wasn't sent, use a dummy message
            if message is None:
                message = DummyMessage()
            # cache the message
            self.notifications[str(guild_id)][category] = message
        # delete it if it should be temporary
        if config["persistence"] == "delete_immediately":
            await self.delete_notification(
                config=config,
                guild_id=guild_id,
                category=category
            )

    async def delete_notification(self, config: dict, guild_id: int, category: str):
        """
        delete the cached notification
        """
        if config.get(category, True):
            # check if the message exists
            message = self.notifications[str(guild_id)][category]
            if message is not None:
                # check if the message should be deleted
                if config["persistence"] in ("delete_immediately", "delete_after_event"):
                    # delete the message
                    await util_delete_message(message=message)

    async def log_button_notification(self, guild_id: int, category: str) -> None:
        """
        logs the start and end time of each tree event
        """
        # do not log "water" category - this is already done by the treelogging cog
        if category == "water":
            raise KeyError("Watering logs should not be handled by this function")
        # check if the message exists
        message = self.notifications[str(guild_id)][category]
        if message is not None:
            # fetch the time that the message was created at
            created_at = message.created_at
            deleted_at = datetime.now(tz=pytz.utc)
            await self.tree_logs.append_log(
                guild_id=guild_id,
                data = {
                    'start': created_at.strftime(DATETIME_STRING_FORMAT),
                    'end':   deleted_at.strftime(DATETIME_STRING_FORMAT),
                    'type':  category
                }
            )

    @staticmethod
    def substitute_string(match: re.Match, index: int) -> str:
        """
        Replaces a string such as `zero``one``two` with `zero` for index 0.
        """
        group = str(match.group())
        group = group.strip("`").split("``")
        return group[index]

    def tree_has_insect(self, buttons: set, guild_id: int) -> bool:
        """
        checks whether the modal button with the bugnet exists
        """
        # check for "bugnet" (custom emoji, no unicode equivalent)
        if ("bugnet" in buttons) or ("🐛" in buttons):
            return True
        # all buttons become 🧺 for fruit catching,
        # the bugnet button only exists if there is also 💧 and 🔄
        elif "💧" not in buttons:
            # until this function returns False,
            # the following value will be a discord.Message, not None
            if self.notifications[str(guild_id)]["insect"] is not None:
                return True
        # the bugnet button is gone
        return False

    @staticmethod
    def tree_has_basket(buttons: set) -> bool:
        """
        checks whether the modal button with the basket exists
        """
        if ("🧺" in buttons) or ("🍎" in buttons):
            return True
        return False

    async def tree_needs_watering(
        self,
        guild_id: int,
        offset:   int = 1,
        delay:    int = 0
    ) -> tuple[bool, bool]:
        """
        checks whether the current time exceeds the next watering time
        """
        next_water, _ = await self.next_water.fetch_guild(guild_id=guild_id)
        now = datetime.now(tz=pytz.utc)
        # create a "window of time" between the first and second notification
        normal = now + timedelta(seconds=offset) > next_water
        delayed = now - timedelta(seconds=delay) > next_water
        # handle negative delays
        if delay == 0:
            return (False, delayed)
        elif delay > 0:
            return (normal and not delayed, delayed)
        else:
            return (delayed and not normal, normal)

# setup this file as a cog?
async def setup(bot):
    """
    cog setup
    """
    await bot.add_cog(
        TreeNotifCog(
            bot,
            bot.config,
            bot.tree_logs,
            bot.next_water
        )
    )
