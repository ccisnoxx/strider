import time

import strider
from strider.utils.webdriver import WebDriver


class TestRender(strider.AirSpider):
    def start_requests(self):
        yield strider.Request("http://www.baidu.com", render=True)

    def parse(self, request, response):
        browser: WebDriver = response.browser
        browser.find_element_by_id("kw").send_keys("strider")
        browser.find_element_by_id("su").click()
        time.sleep(5)
        print(browser.page_source)


if __name__ == "__main__":
    TestRender().start()
