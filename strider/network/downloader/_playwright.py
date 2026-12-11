# -*- coding: utf-8 -*-
"""
Created on 2022/9/7 4:05 PM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import strider.setting as setting
import strider.utils.tools as tools
from strider.network.downloader.base import RenderDownloader
from strider.network.response import Response
from strider.utils.webdriver import WebDriverPool, PlaywrightDriver
from strider.utils.webdriver.webdriver_pool import IsolatedWebDriverPool


class PlaywrightDownloader(RenderDownloader):
    webdriver_pool: WebDriverPool = None

    def __init__(self, config: dict = None, *, use_global_setting: bool = True):
        self._use_global_setting = bool(use_global_setting)
        self._config = dict(config or {})
        self._inst_pool = None

    def _effective_config(self) -> dict:
        if self._use_global_setting:
            merged = dict(getattr(setting, "PLAYWRIGHT", {}) or {})
            merged.update(self._config)
            return merged
        return self._config

    @property
    def _webdriver_pool(self):
        if not self._use_global_setting:
            if self._inst_pool is None:
                self._inst_pool = IsolatedWebDriverPool(
                    **self._effective_config(),
                    driver_cls=PlaywrightDriver,
                    thread_safe=True,
                )
            return self._inst_pool
        if not self.__class__.webdriver_pool:
            self.__class__.webdriver_pool = WebDriverPool(
                **self._effective_config(),
                driver_cls=PlaywrightDriver,
                thread_safe=True,
            )

        return self.__class__.webdriver_pool

    def download(self, request) -> Response:
        cfg = self._effective_config()
        # 代理优先级 自定义 > 配置文件 > 随机
        if request.custom_proxies:
            proxy = request.get_proxy()
        elif cfg.get("proxy"):
            proxy = cfg.get("proxy")
        else:
            proxy = request.get_proxy()

        # user_agent优先级 自定义 > 配置文件 > 随机
        if request.custom_ua:
            user_agent = request.get_user_agent()
        elif cfg.get("user_agent"):
            user_agent = cfg.get("user_agent")
        else:
            user_agent = request.get_user_agent()

        cookies = request.get_cookies()
        url = request.url
        render_time = request.render_time or cfg.get("render_time")
        wait_until = cfg.get("wait_until") or "domcontentloaded"
        if request.get_params():
            url = tools.joint_url(url, request.get_params())

        driver: PlaywrightDriver = self._webdriver_pool.get(
            user_agent=user_agent, proxy=proxy
        )
        try:
            if cookies:
                driver.url = url
                driver.cookies = cookies
            http_response = driver.page.goto(url, wait_until=wait_until)
            status_code = http_response.status if http_response is not None else 200

            if render_time:
                tools.delay_time(render_time)

            html = driver.page.content()
            response = Response.from_dict(
                {
                    "url": driver.page.url,
                    "cookies": driver.cookies,
                    "_content": html.encode(),
                    "status_code": status_code,
                    "elapsed": 666,
                    "headers": {
                        "User-Agent": driver.user_agent,
                        "Cookie": tools.cookies2str(driver.cookies),
                    },
                }
            )

            response.driver = driver
            response.browser = driver
            return response
        except Exception as e:
            self._webdriver_pool.remove(driver)
            raise e

    def close(self, driver):
        if driver:
            self._webdriver_pool.remove(driver)

    def put_back(self, driver):
        """
        释放浏览器对象
        """
        self._webdriver_pool.put(driver)

    def close_all(self):
        """
        关闭所有浏览器
        """
        # 不支持
        # self._webdriver_pool.close()
        pass
