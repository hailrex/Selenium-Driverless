from selenium_driverless import webdriver
import asyncio


async def main():
    # Authenticated HTTP(S) proxy. Both of these formats work:
    #   "http://user:pass@host:port"
    #   "host:port:user:pass"
    #
    # Applied at browser launch via --proxy-server + a tiny local relay that
    # injects the credentials. This needs NO extension, so it keeps working on
    # Chrome 142+ where --load-extension (and the old extension-based proxy auth)
    # was removed. See https://github.com/seleniumbase/SeleniumBase/issues/4053
    proxy = "http://user1:passwrd1@example.proxy.com:5001"

    options = webdriver.ChromeOptions()
    options.single_proxy = proxy

    async with webdriver.Chrome(options=options) as driver:
        await driver.get("https://api.ipify.org?format=json", wait_load=True)
        print(await driver.execute_script("return document.body.innerText"))

    # socks5 with credentials is still not supported, due to
    # https://bugs.chromium.org/p/chromium/issues/detail?id=1309413


asyncio.run(main())
