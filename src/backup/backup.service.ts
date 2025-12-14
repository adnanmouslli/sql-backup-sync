import { Injectable, Logger } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import { exec } from 'child_process';
import * as path from 'path';
import * as fs from 'fs';
import * as zlib from 'zlib';
import { pipeline } from 'stream/promises';
import SFTPClient from 'ssh2-sftp-client';
import { Client } from 'ssh2';
import * as cliProgress from 'cli-progress';

@Injectable()
export class BackupService {
  private readonly logger = new Logger(BackupService.name);

  private LOCAL_DB = process.env.LOCAL_DB || 'hr_arabic';
  private LOCAL_SQL_INSTANCE = process.env.LOCAL_SQL_INSTANCE || 'localhost\\SQLEXPRESS';
  private LOCAL_BACKUP_DIR = process.env.LOCAL_BACKUP_DIR || 'C:\\db_backups';

  private VPS_IP = process.env.VPS_IP!;
  private VPS_USER = process.env.VPS_USER!;
  private VPS_PASSWORD = process.env.VPS_PASSWORD!;
  private VPS_PORT = parseInt(process.env.VPS_PORT || '22');
  private VPS_REMOTE_DIR = process.env.VPS_REMOTE_DIR || '/tmp';
  private VPS_DB = process.env.VPS_DB!;
  private VPS_SQL_USER = process.env.VPS_SQL_USER!;
  private VPS_SQL_PASS = process.env.VPS_SQL_PASS!;
  private VPS_SQL_PORT = process.env.VPS_SQL_PORT || '1433';

  // إعدادات الرفع
  private CHUNK_SIZE = 512 * 1024; // 512 KB chunks للاتصالات البطيئة
  private MAX_RETRIES = 5;
  private RETRY_DELAY = 3000; // 3 ثواني
  private USE_COMPRESSION = true; // ضغط الملفات قبل الرفع

  @Cron(CronExpression.EVERY_6_MONTHS)
  async performBackup() {
    this.logger.log('🚀 بدء عملية النسخ الاحتياطي...');

    const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
    const backupName = `${this.LOCAL_DB}-${timestamp}.bak`;
    const backupPath = path.join(this.LOCAL_BACKUP_DIR, backupName);

    try {
      // إنشاء مجلد النسخ الاحتياطية
      if (!fs.existsSync(this.LOCAL_BACKUP_DIR)) {
        fs.mkdirSync(this.LOCAL_BACKUP_DIR, { recursive: true });
      }

      // أخذ نسخة احتياطية
      this.logger.log('📦 إنشاء النسخة الاحتياطية...');
      
      // محاولة مع الضغط أولاً (للنسخ غير Express)
      let backupCommand = `sqlcmd -S "${this.LOCAL_SQL_INSTANCE}" -E -Q "BACKUP DATABASE [${this.LOCAL_DB}] TO DISK='${backupPath}' WITH INIT, COMPRESSION"`;
      
      try {
        await this.execCommand(backupCommand);
        this.logger.log(`✅ تم إنشاء النسخة الاحتياطية مع الضغط: ${backupPath}`);
      } catch (error) {
        // إذا فشل الضغط (Express Edition)، جرب بدون ضغط
        if (error.message.includes('COMPRESSION') || error.message.includes('Express Edition')) {
          this.logger.warn('⚠️ SQL Server Express لا يدعم الضغط، جاري المحاولة بدون ضغط...');
          backupCommand = `sqlcmd -S "${this.LOCAL_SQL_INSTANCE}" -E -Q "BACKUP DATABASE [${this.LOCAL_DB}] TO DISK='${backupPath}' WITH INIT"`;
          await this.execCommand(backupCommand);
          this.logger.log(`✅ تم إنشاء النسخة الاحتياطية: ${backupPath}`);
        } else {
          throw error;
        }
      }

      // التحقق من وجود الملف
      if (!fs.existsSync(backupPath)) {
        throw new Error(`ملف النسخة الاحتياطية غير موجود: ${backupPath}`);
      }

      const fileSize = fs.statSync(backupPath).size / (1024 * 1024);
      this.logger.log(`📊 حجم الملف الأصلي: ${fileSize.toFixed(2)} MB`);

      // ضغط الملف إذا كان الضغط مفعل
      let fileToUpload = backupPath;
      if (this.USE_COMPRESSION) {
        this.logger.log('🗜️ جاري ضغط الملف...');
        const compressedPath = await this.compressFile(backupPath);
        const compressedSize = fs.statSync(compressedPath).size / (1024 * 1024);
        const compressionRatio = ((1 - compressedSize / fileSize) * 100).toFixed(1);
        this.logger.log(`✅ تم الضغط بنجاح. الحجم الجديد: ${compressedSize.toFixed(2)} MB (تخفيض ${compressionRatio}%)`);
        fileToUpload = compressedPath;
      }

      // رفع النسخة إلى الـ VPS مع progress
      this.logger.log('📤 بدء رفع الملف إلى VPS...');
      const uploadedFileName = path.basename(fileToUpload);
      const remotePath = await this.uploadToVPSWithProgress(fileToUpload, uploadedFileName);
      this.logger.log('✅ تم رفع الملف بنجاح.');

      // استعادة النسخة داخل الـ VPS
      // ملاحظة: إذا كان الملف مضغوط، سيتم فك الضغط داخل Docker تلقائياً
      this.logger.log('🔄 تنفيذ الاستعادة على VPS...');
      await this.restoreOnVPS(remotePath);
      this.logger.log('✅ تمت الاستعادة بنجاح.');

      // حذف الملف المضغوط المؤقت
      if (this.USE_COMPRESSION && fs.existsSync(fileToUpload)) {
        fs.unlinkSync(fileToUpload);
      }

      // تنظيف النسخ القديمة
      // this.cleanupOldBackups();
      this.logger.log('✅ اكتملت عملية النسخ الاحتياطي بنجاح! 🎉');
    } catch (error) {
      this.logger.error('❌ فشلت عملية النسخ الاحتياطي:', error);
      throw error;
    }
  }

  /**
   * ضغط الملف باستخدام gzip
   */
  private async compressFile(filePath: string): Promise<string> {
    const compressedPath = `${filePath}.gz`;
    
    const source = fs.createReadStream(filePath);
    const destination = fs.createWriteStream(compressedPath);
    const gzip = zlib.createGzip({ level: 6 }); // مستوى ضغط متوازن

    await pipeline(source, gzip, destination);
    
    return compressedPath;
  }

  /**
   * رفع الملف مع عرض التقدم والمحاولة مجددًا عند الفشل
   */
  private async uploadToVPSWithProgress(
    localPath: string,
    fileName: string,
    attempt = 1
  ): Promise<string> {
    const sftp = new SFTPClient();

    try {
      this.logger.log(`🔌 الاتصال بـ VPS: ${this.VPS_IP}:${this.VPS_PORT} (محاولة ${attempt}/${this.MAX_RETRIES})`);

      await sftp.connect({
        host: this.VPS_IP,
        port: this.VPS_PORT,
        username: this.VPS_USER,
        password: this.VPS_PASSWORD,
        readyTimeout: 60000,
        keepaliveInterval: 10000,
        keepaliveCountMax: 3,
        algorithms: {
          compress: ['zlib@openssh.com', 'zlib', 'none']
        }
      });

      const remotePath = `${this.VPS_REMOTE_DIR}/${fileName}`;
      const fileSize = fs.statSync(localPath).size;
      
      this.logger.log(`📤 رفع الملف: ${fileName} (${(fileSize / (1024 * 1024)).toFixed(2)} MB)`);

      // Progress bar setup
      const progressBar = new cliProgress.SingleBar({
        format: '📊 التقدم |{bar}| {percentage}% | {value}/{total} MB | السرعة: {speed} KB/s | المتبقي: {eta_formatted}',
        barCompleteChar: '\u2588',
        barIncompleteChar: '\u2591',
        hideCursor: true,
      });

      const totalMB = fileSize / (1024 * 1024);
      progressBar.start(Math.ceil(totalMB), 0, {
        speed: 0,
      });

      let uploadedBytes = 0;
      let lastUpdate = Date.now();
      let lastBytes = 0;

      await sftp.put(localPath, remotePath, {
        step: (transferred, chunk, total) => {
          uploadedBytes = transferred;
          const uploadedMB = transferred / (1024 * 1024);
          
          // حساب السرعة
          const now = Date.now();
          const timeDiff = (now - lastUpdate) / 1000; // بالثواني
          
          if (timeDiff >= 0.5) { // تحديث كل نصف ثانية
            const bytesDiff = transferred - lastBytes;
            const speedKBps = (bytesDiff / 1024) / timeDiff;
            
            progressBar.update(Math.ceil(uploadedMB), {
              speed: speedKBps.toFixed(2),
            });
            
            lastUpdate = now;
            lastBytes = transferred;
          }
        }
      });

      progressBar.stop();
      this.logger.log(`✅ تم رفع الملف إلى: ${remotePath}`);
      
      return remotePath;

    } catch (error) {
      this.logger.error(`❌ فشل الرفع في المحاولة ${attempt}: ${error.message}`);

      if (attempt < this.MAX_RETRIES) {
        this.logger.warn(`⏳ إعادة المحاولة بعد ${this.RETRY_DELAY / 1000} ثانية...`);
        await this.sleep(this.RETRY_DELAY);
        return this.uploadToVPSWithProgress(localPath, fileName, attempt + 1);
      } else {
        throw new Error(`فشل الرفع بعد ${this.MAX_RETRIES} محاولات: ${error.message}`);
      }
    } finally {
      await sftp.end();
    }
  }

  /**
   * بديل: استخدام rsync للرفع (أسرع وأكثر موثوقية)
   * يتطلب تثبيت rsync على Windows و VPS
   */
  private async uploadWithRsync(localPath: string, fileName: string): Promise<string> {
    const remotePath = `${this.VPS_USER}@${this.VPS_IP}:${this.VPS_REMOTE_DIR}/${fileName}`;
    
    // rsync مع ضغط وإظهار التقدم واستئناف الرفع
    const rsyncCommand = `rsync -avz --progress --partial --timeout=300 --bwlimit=5000 "${localPath}" "${remotePath}"`;
    
    this.logger.log(`🔄 استخدام rsync للرفع...`);
    this.logger.debug(`Command: ${rsyncCommand}`);

    return new Promise((resolve, reject) => {
      const process = exec(rsyncCommand, { maxBuffer: 10 * 1024 * 1024 }, (error, stdout, stderr) => {
        if (error) {
          this.logger.error(`rsync error: ${stderr}`);
          reject(error);
        } else {
          this.logger.log('✅ rsync completed successfully');
          resolve(`${this.VPS_REMOTE_DIR}/${fileName}`);
        }
      });

      // عرض مخرجات rsync في الوقت الفعلي
      process.stdout?.on('data', (data) => {
        const output = data.toString().trim();
        if (output.includes('%')) {
          this.logger.log(`📊 ${output}`);
        }
      });
    });
  }

  /**
   * تنظيف ملف من الحاوية (اختياري)
   */
  private async cleanupContainerFile(containerPath: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const ssh = new Client();
      
      // Timeout قصير للتنظيف
      const timeout = setTimeout(() => {
        ssh.end();
        reject(new Error('Timeout during cleanup'));
      }, 10000); // 10 ثواني فقط

      ssh.on('ready', () => {
        const cleanupCommand = `docker exec sqlserver-hr rm -f "${containerPath}"`;
        
        ssh.exec(cleanupCommand, (err, stream) => {
          if (err) {
            clearTimeout(timeout);
            ssh.end();
            reject(err);
            return;
          }

          stream.on('close', (code) => {
            clearTimeout(timeout);
            ssh.end();
            if (code === 0) {
              resolve();
            } else {
              reject(new Error(`Cleanup failed with code ${code}`));
            }
          });
        });
      })
      .on('error', (err) => {
        clearTimeout(timeout);
        reject(err);
      })
      .connect({
        host: this.VPS_IP,
        port: this.VPS_PORT,
        username: this.VPS_USER,
        password: this.VPS_PASSWORD,
        readyTimeout: 5000,
      });
    });
  }

  private execCommand(cmd: string): Promise<void> {
    return new Promise((resolve, reject) => {
      exec(cmd, { timeout: 300000, maxBuffer: 10 * 1024 * 1024 }, (error, stdout, stderr) => {
        // التحقق من وجود رسائل خطأ في المخرجات
        const output = stdout + stderr;
        const hasError = output.includes('Msg ') && 
                        (output.includes('Level 16') || output.includes('Level 17') || 
                         output.includes('is terminating abnormally'));
        
        if (error || hasError) {
          const errorMsg = stderr || stdout || error?.message || 'Unknown error';
          this.logger.error(`خطأ في تنفيذ الأمر: ${errorMsg}`);
          reject(new Error(errorMsg));
        } else {
          if (stdout && !stdout.includes('Processed')) {
            this.logger.debug(`المخرجات: ${stdout}`);
          } else if (stdout) {
            this.logger.log(`✅ ${stdout.trim()}`);
          }
          resolve();
        }
      });
    });
  }

  private async restoreOnVPS(remotePath: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const ssh = new Client();
      const fileName = path.basename(remotePath);
      const isCompressed = fileName.endsWith('.gz');
      
      // Timeout للحماية من التعليق
      const timeout = setTimeout(() => {
        ssh.end();
        reject(new Error('انتهت مهلة عملية الاستعادة (timeout)'));
      }, 180000); // 3 دقائق

      ssh.on('ready', () => {
        this.logger.log('🔌 تم الاتصال بـ VPS عبر SSH');

        let decompressCommand = '';
        let finalRemotePath = remotePath;
        let containerPath: string;

        if (isCompressed) {
          // فك الضغط على VPS نفسه (وليس داخل الحاوية)
          this.logger.log('🗜️ فك الضغط على VPS...');
          finalRemotePath = remotePath.replace('.gz', '');
          decompressCommand = `gunzip -f "${remotePath}" && `;
          containerPath = `/tmp/${path.basename(finalRemotePath)}`;
        } else {
          containerPath = `/tmp/${fileName}`;
        }

        // نسخ الملف غير المضغوط إلى الحاوية
        const copyCommand = `docker cp "${finalRemotePath}" sqlserver-hr:"${containerPath}"`;
        
        // أمر الاستعادة
        const restoreCommand = `docker exec sqltools-hr /opt/mssql-tools/bin/sqlcmd -S sqlserver-hr -U ${this.VPS_SQL_USER} -P "${this.VPS_SQL_PASS}" -Q "RESTORE DATABASE [${this.VPS_DB}] FROM DISK='${containerPath}' WITH REPLACE, MOVE '${this.LOCAL_DB}' TO '/var/opt/mssql/data/${this.VPS_DB}.mdf', MOVE '${this.LOCAL_DB}_log' TO '/var/opt/mssql/data/${this.VPS_DB}_log.ldf'"`;
        
        // أمر التنظيف (حذف من VPS فقط - التنظيف من الحاوية سيتم بشكل منفصل)
        const cleanupVPSCommand = `rm -f "${finalRemotePath}"`;

        // دمج الأوامر الأساسية (بدون تنظيف الحاوية لتجنب التعليق)
        const fullCommand = `${decompressCommand}${copyCommand} && ${restoreCommand} && ${cleanupVPSCommand}`;

        this.logger.debug(`تنفيذ سلسلة الاستعادة الكاملة...`);
        this.logger.debug(`الأمر: ${fullCommand.substring(0, 150)}...`);

        ssh.exec(fullCommand, (err, stream) => {
          if (err) {
            clearTimeout(timeout);
            this.logger.error(`خطأ SSH exec: ${err.message}`);
            ssh.end();
            reject(err);
            return;
          }

          let output = '';
          let errorOutput = '';

          stream.on('close', (code) => {
            clearTimeout(timeout);
            
            this.logger.debug(`كود الإنهاء: ${code}`);
            
            if (code === 0) {
              this.logger.log('✅ تمت سلسلة الاستعادة بنجاح');
              
              // محاولة تنظيف الحاوية بشكل منفصل (اختياري)
              this.cleanupContainerFile(containerPath)
                .then(() => this.logger.log('🧹 تم تنظيف ملف الحاوية'))
                .catch(err => this.logger.warn(`⚠️ لم يتم تنظيف ملف الحاوية: ${err.message}`))
                .finally(() => {
                  ssh.end();
                  resolve();
                });
            } else {
              this.logger.error(`فشلت الاستعادة. الكود: ${code}`);
              this.logger.error(`المخرجات: ${output}`);
              this.logger.error(`الأخطاء: ${errorOutput}`);
              ssh.end();
              reject(new Error(`فشلت الاستعادة (كود ${code}): ${errorOutput || output}`));
            }
          });

          stream.on('data', (data) => {
            output += data.toString();
            const text = data.toString().trim();
            if (text) {
              this.logger.debug(`[OUTPUT] ${text}`);
            }
          });

          stream.stderr.on('data', (data) => {
            errorOutput += data.toString();
            const text = data.toString().trim();
            if (text && !text.includes('WARNING')) { // تجاهل التحذيرات البسيطة
              this.logger.warn(`[STDERR] ${text}`);
            }
          });
        });
      })
      .on('error', (err) => {
        clearTimeout(timeout);
        this.logger.error(`خطأ في الاتصال SSH: ${err.message}`);
        reject(err);
      })
      .connect({
        host: this.VPS_IP,
        port: this.VPS_PORT,
        username: this.VPS_USER,
        password: this.VPS_PASSWORD,
        readyTimeout: 60000,
        keepaliveInterval: 10000,
      });
    });
  }

  private cleanupOldBackups() {
    try {
      if (!fs.existsSync(this.LOCAL_BACKUP_DIR)) return;

      this.logger.log('🧹 تنظيف النسخ الاحتياطية القديمة...');
      let deletedCount = 0;

      fs.readdirSync(this.LOCAL_BACKUP_DIR).forEach((file) => {
        const fullPath = path.join(this.LOCAL_BACKUP_DIR, file);

        if (!file.endsWith('.bak') && !file.endsWith('.bak.gz')) return;

        const ageDays =
          (Date.now() - fs.statSync(fullPath).mtime.getTime()) /
          (1000 * 60 * 60 * 24);

        if (ageDays > 7) {
          fs.unlinkSync(fullPath);
          deletedCount++;
          this.logger.log(`🗑️ تم حذف النسخة القديمة: ${file}`);
        }
      });

      if (deletedCount === 0) {
        this.logger.log('✅ لا توجد نسخ قديمة للحذف');
      } else {
        this.logger.log(`✅ تم حذف ${deletedCount} نسخة قديمة`);
      }
    } catch (error) {
      this.logger.error(`فشل التنظيف: ${error.message}`);
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * استدعاء يدوي لعملية النسخ الاحتياطي (للاختبار)
   */
  async manualBackup() {
    this.logger.log('🔧 تشغيل النسخ الاحتياطي يدويًا...');
    return this.performBackup();
  }
}