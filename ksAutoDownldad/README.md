# 快手归档

在快手项目目录安装依赖并启动 Web 服务。

```text
python -m pip install -r requirements.txt
python ks_web.py
```

浏览器打开 `http://127.0.0.1:5000`。命令行入口仍可使用 `python ks_manager.py` 和 `python ks_pipeline.py`。

## 目录结构

```text
ksAutoDownldad/
├── ks_web.py / ks_manager.py / ks_pipeline.py    启动入口
├── requirements.txt
├── app/
│   ├── web.py / routes.py                        Flask 应用与页面接口
│   ├── library.py                                SQLite 资料库与任务记录
│   ├── tasks.py / site.py                         任务执行与快手站点交互
│   ├── manager.py / legacy_pipeline.py           旧命令行实现与共享组件
│   ├── templates/
│   └── static/
├── docs/                                         设计文档
└── data/                                         新安装的本地数据库目录
```

## 从旧版本升级

停止旧服务，把新版的三个入口文件和完整的 `app/` 放进原快手项目目录，再用原命令启动。页面模板和静态资源随 `app/` 一起更新。现有的启动脚本若与 `ks_web.py` 同目录，可以继续使用。

数据库从以下位置依次选择。

1. `KS_DB_PATH` 指定的文件。自定义路径的父目录需要已存在。
2. 原项目目录内已存在的 `ks_manager.db`。
3. 新安装使用 `data/ks_manager.db`，首次启动时创建。

旧数据库继续在原位读写，下载目录设置和已登记的博主路径沿用库里的记录。新博主的媒体保存位置在 Web 的「设置」中配置。可用 `KS_WEB_PORT` 更改 Web 监听端口。

工作流和历史数据说明见[设计文档一期](docs/设计文档一期.md)。
