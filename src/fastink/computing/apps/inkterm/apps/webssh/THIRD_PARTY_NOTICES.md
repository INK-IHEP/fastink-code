# 第三方代码与许可证

## OpenChamber：终端历史净化逻辑

`history.py` 里的"查询类"控制序列净化规则移植自 OpenChamber 的
`packages/web/server/lib/terminal/history.ts`（上游版本 `3a0dbea`），把 TypeScript 改写成 Python，
净化规则本身照搬，没有增加也没有删减。`server/tests/test_webssh_history.py` 的前 11 个用例同样移植自
该仓库的 `packages/web/server/lib/terminal/history.test.js`。

上游以 MIT 许可发布，下面是许可证全文。

```text
MIT License

Copyright (c) 2025 Bohdan Triapitsyn

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```
